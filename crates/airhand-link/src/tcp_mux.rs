//! Multiplexed logical streams and datagrams over a single TCP connection.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const HEADER_LEN: usize = 9;
const MAX_FRAME_PAYLOAD: usize = 64 * 1024;
const MAX_STREAM_BYTES: u64 = 64 * 1024 * 1024;
const ACCEPT_QUEUE: usize = 128;
const DATAGRAM_QUEUE: usize = 64;
const STREAM_QUEUE: usize = 16;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    OpenUni = 0,
    Data = 1,
    Fin = 2,
    Datagram = 3,
}

impl TryFrom<u8> for Kind {
    type Error = io::Error;

    fn try_from(value: u8) -> io::Result<Self> {
        match value {
            0 => Ok(Self::OpenUni),
            1 => Ok(Self::Data),
            2 => Ok(Self::Fin),
            3 => Ok(Self::Datagram),
            _ => Err(invalid_data("unknown frame kind")),
        }
    }
}

struct Frame {
    stream_id: u32,
    kind: Kind,
    payload: Bytes,
}

#[derive(Clone)]
struct CloseInfo {
    kind: io::ErrorKind,
    message: String,
}

enum StreamEvent {
    Data(Bytes),
    Fin,
}

struct IncomingStream {
    tx: mpsc::Sender<StreamEvent>,
    opened: bool,
    finished: bool,
    received: u64,
}

struct Inner {
    writer: Arc<AsyncMutex<OwnedWriteHalf>>,
    next_stream_id: AtomicU32,
    bi_opened: AtomicBool,
    bi_recv: Mutex<Option<mpsc::Receiver<StreamEvent>>>,
    accept_tx: mpsc::Sender<TcpRecvStream>,
    accept_rx: AsyncMutex<mpsc::Receiver<TcpRecvStream>>,
    datagram_send_tx: mpsc::Sender<Bytes>,
    datagram_tx: mpsc::Sender<Bytes>,
    datagram_rx: AsyncMutex<mpsc::Receiver<Bytes>>,
    streams: AsyncMutex<HashMap<u32, IncomingStream>>,
    closed_tx: watch::Sender<Option<CloseInfo>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

/// The synchronous result of enqueueing an outbound datagram; awaiting it returns that result.
pub struct QueuedDatagram {
    result: Option<io::Result<()>>,
}

impl QueuedDatagram {
    fn new(result: io::Result<()>) -> Self {
        Self {
            result: Some(result),
        }
    }

    pub fn into_result(mut self) -> io::Result<()> {
        self.result.take().unwrap_or_else(already_completed)
    }
}

impl Future for QueuedDatagram {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(self.result.take().unwrap_or_else(already_completed))
    }
}

fn already_completed() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "datagram enqueue result was already consumed",
    ))
}

impl Inner {
    fn closed_error(&self) -> Option<io::Error> {
        self.closed_tx
            .borrow()
            .as_ref()
            .map(|info| io::Error::new(info.kind, info.message.clone()))
    }

    fn install_tasks(&self, tasks: Vec<JoinHandle<()>>) {
        let mut stored = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        if self.closed_error().is_some() {
            for task in tasks {
                task.abort();
            }
        } else {
            stored.extend(tasks);
        }
    }

    fn fail(&self, error: io::Error) {
        let info = CloseInfo {
            kind: error.kind(),
            message: error.to_string(),
        };
        let first = self.closed_tx.send_if_modified(|closed| {
            if closed.is_some() {
                false
            } else {
                *closed = Some(info);
                true
            }
        });
        if !first {
            return;
        }

        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        for task in tasks.drain(..) {
            task.abort();
        }
        drop(tasks);

        let writer = self.writer.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = writer.lock().await.shutdown().await;
            });
        }
    }

    async fn send_frame(&self, frame: Frame) -> io::Result<()> {
        if frame.payload.len() > MAX_FRAME_PAYLOAD {
            return Err(invalid_input("frame payload exceeds 64 KiB"));
        }
        if let Some(error) = self.closed_error() {
            return Err(error);
        }

        let len = u32::try_from(frame.payload.len())
            .map_err(|_| invalid_input("frame payload length does not fit u32"))?;
        let mut header = [0u8; HEADER_LEN];
        header[..4].copy_from_slice(&frame.stream_id.to_be_bytes());
        header[4] = frame.kind as u8;
        header[5..].copy_from_slice(&len.to_be_bytes());

        let mut writer = self.writer.lock().await;
        if let Some(error) = self.closed_error() {
            return Err(error);
        }
        if let Err(error) = writer.write_all(&header).await {
            self.fail(io::Error::new(error.kind(), error.to_string()));
            return Err(error);
        }
        if let Err(error) = writer.write_all(&frame.payload).await {
            self.fail(io::Error::new(error.kind(), error.to_string()));
            return Err(error);
        }
        Ok(())
    }

    async fn dispatch(&self, frame: Frame) -> io::Result<()> {
        match frame.kind {
            Kind::OpenUni => {
                if !frame.payload.is_empty() {
                    return Err(invalid_data("OPEN_UNI frame must be empty"));
                }
                if frame.stream_id == 0 {
                    let mut streams = self.streams.lock().await;
                    let stream = streams
                        .get_mut(&0)
                        .ok_or_else(|| invalid_data("missing bidirectional stream state"))?;
                    if stream.opened {
                        return Err(invalid_data("duplicate bidirectional OPEN_UNI"));
                    }
                    stream.opened = true;
                    return Ok(());
                }

                let (tx, rx) = mpsc::channel(STREAM_QUEUE);
                {
                    let mut streams = self.streams.lock().await;
                    if streams.contains_key(&frame.stream_id) {
                        return Err(invalid_data("duplicate OPEN_UNI stream_id"));
                    }
                    streams.insert(
                        frame.stream_id,
                        IncomingStream {
                            tx,
                            opened: true,
                            finished: false,
                            received: 0,
                        },
                    );
                }
                let stream = TcpRecvStream::new(frame.stream_id, rx, self.closed_tx.subscribe());
                self.accept_tx
                    .send(stream)
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "accept queue closed"))
            }
            Kind::Data => {
                if frame.payload.is_empty() {
                    return Err(invalid_data("DATA frame must not be empty"));
                }
                let tx = {
                    let mut streams = self.streams.lock().await;
                    let stream = streams
                        .get_mut(&frame.stream_id)
                        .ok_or_else(|| invalid_data("DATA for unopened stream"))?;
                    if !stream.opened || stream.finished {
                        return Err(invalid_data("DATA for closed stream"));
                    }
                    stream.received = stream
                        .received
                        .checked_add(frame.payload.len() as u64)
                        .filter(|n| *n <= MAX_STREAM_BYTES)
                        .ok_or_else(|| invalid_data("stream exceeds 64 MiB"))?;
                    stream.tx.clone()
                };
                let _ = tx.send(StreamEvent::Data(frame.payload)).await;
                Ok(())
            }
            Kind::Fin => {
                if !frame.payload.is_empty() {
                    return Err(invalid_data("FIN frame must be empty"));
                }
                let tx = {
                    let mut streams = self.streams.lock().await;
                    let stream = streams
                        .get_mut(&frame.stream_id)
                        .ok_or_else(|| invalid_data("FIN for unopened stream"))?;
                    if !stream.opened || stream.finished {
                        return Err(invalid_data("duplicate FIN or FIN before OPEN_UNI"));
                    }
                    stream.finished = true;
                    stream.tx.clone()
                };
                let _ = tx.send(StreamEvent::Fin).await;
                Ok(())
            }
            Kind::Datagram => {
                if frame.payload.is_empty() {
                    return Ok(());
                }
                self.datagram_tx
                    .send(frame.payload)
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "datagram queue closed"))
            }
        }
    }
}

/// A multiplexed connection over one TCP socket.
pub struct TcpMuxConnection {
    inner: Arc<Inner>,
}

impl TcpMuxConnection {
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Ok(Self::from_stream(TcpStream::connect(addr).await?))
    }

    pub fn from_stream(stream: TcpStream) -> Self {
        let (reader, writer) = stream.into_split();
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
        let (datagram_send_tx, mut datagram_send_rx) = mpsc::channel(DATAGRAM_QUEUE);
        let (datagram_tx, datagram_rx) = mpsc::channel(DATAGRAM_QUEUE);
        let (bi_tx, bi_rx) = mpsc::channel(STREAM_QUEUE);
        let mut streams = HashMap::new();
        streams.insert(
            0,
            IncomingStream {
                tx: bi_tx,
                opened: false,
                finished: false,
                received: 0,
            },
        );
        let (closed_tx, _) = watch::channel(None);
        let inner = Arc::new(Inner {
            writer: Arc::new(AsyncMutex::new(writer)),
            next_stream_id: AtomicU32::new(1),
            bi_opened: AtomicBool::new(false),
            bi_recv: Mutex::new(Some(bi_rx)),
            accept_tx,
            accept_rx: AsyncMutex::new(accept_rx),
            datagram_send_tx,
            datagram_tx,
            datagram_rx: AsyncMutex::new(datagram_rx),
            streams: AsyncMutex::new(streams),
            closed_tx,
            tasks: Mutex::new(Vec::new()),
        });

        let read_inner = inner.clone();
        let read_task = tokio::spawn(async move {
            if let Err(error) = read_loop(reader, &read_inner).await {
                read_inner.fail(error);
            }
        });

        let datagram_inner = inner.clone();
        let datagram_task = tokio::spawn(async move {
            let mut closed = datagram_inner.closed_tx.subscribe();
            loop {
                tokio::select! {
                    datagram = datagram_send_rx.recv() => match datagram {
                        Some(payload) => {
                            if let Err(error) = datagram_inner.send_frame(Frame {
                                stream_id: 0,
                                kind: Kind::Datagram,
                                payload,
                            }).await {
                                datagram_inner.fail(error);
                                return;
                            }
                        }
                        None => return,
                    },
                    result = closed.changed() => {
                        if result.is_err() || datagram_inner.closed_error().is_some() {
                            return;
                        }
                    }
                }
            }
        });

        let heartbeat_inner = inner.clone();
        let heartbeat_task = tokio::spawn(async move {
            let start = Instant::now() + HEARTBEAT_INTERVAL;
            let mut heartbeat = tokio::time::interval_at(start, HEARTBEAT_INTERVAL);
            let mut closed = heartbeat_inner.closed_tx.subscribe();
            loop {
                if heartbeat_inner.closed_error().is_some() {
                    return;
                }
                tokio::select! {
                    _ = heartbeat.tick() => {
                        if let Err(error) = heartbeat_inner.send_frame(Frame {
                            stream_id: 0,
                            kind: Kind::Datagram,
                            payload: Bytes::new(),
                        }).await {
                            heartbeat_inner.fail(error);
                            return;
                        }
                    }
                    result = closed.changed() => {
                        if result.is_err() || heartbeat_inner.closed_error().is_some() {
                            return;
                        }
                    }
                }
            }
        });
        inner.install_tasks(vec![read_task, datagram_task, heartbeat_task]);

        Self { inner }
    }

    /// Opens the sole bidirectional stream, using stream ID 0.
    pub async fn open_bi(&self) -> io::Result<(TcpSendStream, TcpRecvStream)> {
        if self
            .inner
            .bi_opened
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(invalid_input("open_bi may only be called once"));
        }
        let recv = self
            .inner
            .bi_recv
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| invalid_input("bidirectional receive stream already taken"))?;
        self.inner
            .send_frame(Frame {
                stream_id: 0,
                kind: Kind::OpenUni,
                payload: Bytes::new(),
            })
            .await?;
        Ok((
            TcpSendStream::new(0, self.inner.clone()),
            TcpRecvStream::new(0, recv, self.inner.closed_tx.subscribe()),
        ))
    }

    pub async fn open_uni(&self) -> io::Result<TcpSendStream> {
        let mut stream_id = self.inner.next_stream_id.load(Ordering::Relaxed);
        loop {
            if stream_id == 0 {
                return Err(invalid_input("stream ID space exhausted"));
            }
            let next = stream_id.wrapping_add(1);
            match self.inner.next_stream_id.compare_exchange_weak(
                stream_id,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(current) => stream_id = current,
            }
        }
        self.inner
            .send_frame(Frame {
                stream_id,
                kind: Kind::OpenUni,
                payload: Bytes::new(),
            })
            .await?;
        Ok(TcpSendStream::new(stream_id, self.inner.clone()))
    }

    pub async fn accept_uni(&self) -> io::Result<TcpRecvStream> {
        if let Some(error) = self.inner.closed_error() {
            return Err(error);
        }
        let mut accept = self.inner.accept_rx.lock().await;
        let mut closed = self.inner.closed_tx.subscribe();
        if let Some(error) = self.inner.closed_error() {
            return Err(error);
        }
        tokio::select! {
            result = accept.recv() => result.ok_or_else(|| {
                self.inner.closed_error().unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                })
            }),
            _ = closed.changed() => Err(self.inner.closed_error().unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
            })),
        }
    }

    /// Enqueues a non-empty datagram synchronously. Awaiting the result remains supported.
    pub fn send_datagram(&self, bytes: Bytes) -> QueuedDatagram {
        let result = if bytes.is_empty() {
            Err(invalid_input("empty datagrams are reserved for heartbeats"))
        } else if bytes.len() > MAX_FRAME_PAYLOAD {
            Err(invalid_input("frame payload exceeds 64 KiB"))
        } else if let Some(error) = self.inner.closed_error() {
            Err(error)
        } else {
            self.inner.datagram_send_tx.try_send(bytes).map_err(|error| {
                match error {
                    mpsc::error::TrySendError::Full(_) => {
                        io::Error::new(io::ErrorKind::WouldBlock, "datagram send queue is full")
                    }
                    mpsc::error::TrySendError::Closed(_) => {
                        self.inner.closed_error().unwrap_or_else(|| {
                            io::Error::new(io::ErrorKind::BrokenPipe, "datagram send queue closed")
                        })
                    }
                }
            })
        };
        QueuedDatagram::new(result)
    }

    pub async fn recv_datagram(&self) -> io::Result<Bytes> {
        if let Some(error) = self.inner.closed_error() {
            return Err(error);
        }
        let mut datagrams = self.inner.datagram_rx.lock().await;
        let mut closed = self.inner.closed_tx.subscribe();
        if let Some(error) = self.inner.closed_error() {
            return Err(error);
        }
        tokio::select! {
            result = datagrams.recv() => result.ok_or_else(|| {
                self.inner.closed_error().unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                })
            }),
            _ = closed.changed() => Err(self.inner.closed_error().unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
            })),
        }
    }

    pub fn close(&self) {
        self.inner.fail(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "connection closed",
        ));
    }
}

impl Drop for TcpMuxConnection {
    fn drop(&mut self) {
        self.close();
    }
}

pub struct TcpSendStream {
    stream_id: u32,
    inner: Arc<Inner>,
    written: u64,
    finished: bool,
}

impl TcpSendStream {
    fn new(stream_id: u32, inner: Arc<Inner>) -> Self {
        Self {
            stream_id,
            inner,
            written: 0,
            finished: false,
        }
    }

    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    pub async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.finished {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "stream is finished"));
        }
        let new_total = self
            .written
            .checked_add(bytes.len() as u64)
            .filter(|n| *n <= MAX_STREAM_BYTES)
            .ok_or_else(|| invalid_input("stream exceeds 64 MiB"))?;
        self.written = new_total;
        for chunk in bytes.chunks(MAX_FRAME_PAYLOAD) {
            self.inner
                .send_frame(Frame {
                    stream_id: self.stream_id,
                    kind: Kind::Data,
                    payload: Bytes::copy_from_slice(chunk),
                })
                .await?;
        }
        Ok(())
    }

    pub async fn finish(&mut self) -> io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.inner
            .send_frame(Frame {
                stream_id: self.stream_id,
                kind: Kind::Fin,
                payload: Bytes::new(),
            })
            .await
    }
}

impl Drop for TcpSendStream {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let inner = self.inner.clone();
        let stream_id = self.stream_id;
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    if let Err(error) = inner
                        .send_frame(Frame {
                            stream_id,
                            kind: Kind::Fin,
                            payload: Bytes::new(),
                        })
                        .await
                    {
                        inner.fail(error);
                    }
                });
            }
            Err(error) => self.inner.fail(io::Error::new(
                io::ErrorKind::BrokenPipe,
                format!("cannot send stream FIN without a Tokio runtime: {error}"),
            )),
        }
    }
}

pub struct TcpRecvStream {
    stream_id: u32,
    rx: mpsc::Receiver<StreamEvent>,
    closed: watch::Receiver<Option<CloseInfo>>,
    current: Bytes,
    finished: bool,
}

impl TcpRecvStream {
    fn new(
        stream_id: u32,
        rx: mpsc::Receiver<StreamEvent>,
        closed: watch::Receiver<Option<CloseInfo>>,
    ) -> Self {
        Self {
            stream_id,
            rx,
            closed,
            current: Bytes::new(),
            finished: false,
        }
    }

    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    pub async fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() || self.finished {
            return Ok(0);
        }
        if let Some(error) = closed_error(&self.closed) {
            return Err(error);
        }
        loop {
            if !self.current.is_empty() {
                let count = buffer.len().min(self.current.len());
                buffer[..count].copy_from_slice(&self.current[..count]);
                self.current.advance(count);
                return Ok(count);
            }

            tokio::select! {
                event = self.rx.recv() => match event {
                    Some(StreamEvent::Data(bytes)) => self.current = bytes,
                    Some(StreamEvent::Fin) => {
                        self.finished = true;
                        return Ok(0);
                    }
                    None => {
                        return Err(closed_error(&self.closed).unwrap_or_else(|| {
                            io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                        }));
                    }
                },
                result = self.closed.changed() => {
                    return Err(closed_error(&self.closed).unwrap_or_else(|| {
                        let message = if result.is_err() {
                            "connection closed"
                        } else {
                            "connection terminated"
                        };
                        io::Error::new(io::ErrorKind::ConnectionAborted, message)
                    }));
                }
            }
        }
    }

    pub async fn read_exact(&mut self, buffer: &mut [u8]) -> io::Result<()> {
        let mut read = 0;
        while read < buffer.len() {
            match self.read(&mut buffer[read..]).await? {
                0 => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "stream reached EOF before filling buffer",
                    ));
                }
                count => read += count,
            }
        }
        Ok(())
    }
}

async fn read_loop(mut reader: OwnedReadHalf, inner: &Arc<Inner>) -> io::Result<()> {
    loop {
        inner.dispatch(read_frame(&mut reader).await?).await?;
    }
}

async fn read_frame(reader: &mut OwnedReadHalf) -> io::Result<Frame> {
    let mut header = [0u8; HEADER_LEN];
    if reader.read(&mut header[..1]).await? == 0 {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "TCP peer closed the connection",
        ));
    }
    reader.read_exact(&mut header[1..]).await?;
    let stream_id = u32::from_be_bytes(header[..4].try_into().unwrap());
    let kind = Kind::try_from(header[4])?;
    let len = u32::from_be_bytes(header[5..].try_into().unwrap()) as usize;
    if len > MAX_FRAME_PAYLOAD {
        return Err(invalid_data("frame payload exceeds 64 KiB"));
    }
    let mut payload = vec![0; len];
    if len > 0 {
        reader.read_exact(&mut payload).await?;
    }
    Ok(Frame {
        stream_id,
        kind,
        payload: Bytes::from(payload),
    })
}

fn closed_error(closed: &watch::Receiver<Option<CloseInfo>>) -> Option<io::Error> {
    closed
        .borrow()
        .as_ref()
        .map(|info| io::Error::new(info.kind, info.message.clone()))
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn pair() -> (TcpMuxConnection, TcpMuxConnection) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepting = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client = TcpMuxConnection::connect(addr).await.unwrap();
        let server = TcpMuxConnection::from_stream(accepting.await.unwrap());
        (client, server)
    }

    async fn read_to_end(stream: &mut TcpRecvStream) -> io::Result<Vec<u8>> {
        let mut result = Vec::new();
        let mut buffer = [0; 1024];
        loop {
            let count = stream.read(&mut buffer).await?;
            if count == 0 {
                return Ok(result);
            }
            result.extend_from_slice(&buffer[..count]);
        }
    }

    #[tokio::test]
    async fn bidirectional_stream_sends_and_receives_once() {
        let (client, server) = pair().await;
        let (mut client_send, mut client_recv) = client.open_bi().await.unwrap();
        let (mut server_send, mut server_recv) = server.open_bi().await.unwrap();

        client_send.write_all(b"client").await.unwrap();
        client_send.finish().await.unwrap();
        let mut client_message = [0; 6];
        server_recv.read_exact(&mut client_message).await.unwrap();
        assert_eq!(&client_message, b"client");
        assert_eq!(server_recv.read(&mut [0; 1]).await.unwrap(), 0);

        server_send.write_all(b"server").await.unwrap();
        server_send.finish().await.unwrap();
        let mut server_message = [0; 6];
        client_recv.read_exact(&mut server_message).await.unwrap();
        assert_eq!(&server_message, b"server");
        assert_eq!(client_recv.read(&mut [0; 1]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn uni_stream_reassembles_writes_and_returns_eof() {
        let (client, server) = pair().await;
        let mut send = client.open_uni().await.unwrap();
        send.write_all(b"first ").await.unwrap();
        send.write_all(b"second").await.unwrap();
        send.finish().await.unwrap();

        let mut recv = server.accept_uni().await.unwrap();
        assert_eq!(recv.stream_id(), send.stream_id());
        assert_eq!(read_to_end(&mut recv).await.unwrap(), b"first second");
        assert_eq!(recv.read(&mut [0; 1]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn sends_and_receives_datagram() {
        let (client, server) = pair().await;
        client
            .send_datagram(Bytes::from_static(b"datagram"))
            .await
            .unwrap();
        assert_eq!(
            server.recv_datagram().await.unwrap(),
            Bytes::from_static(b"datagram")
        );
    }

    #[tokio::test]
    async fn concurrent_uni_streams_remain_separate() {
        let (client, server) = pair().await;
        let (mut first, mut second) = (
            client.open_uni().await.unwrap(),
            client.open_uni().await.unwrap(),
        );
        let (first_id, second_id) = (first.stream_id(), second.stream_id());
        let first_write = async {
            first.write_all(b"first-").await.unwrap();
            first.write_all(b"stream").await.unwrap();
            first.finish().await.unwrap();
        };
        let second_write = async {
            second.write_all(b"second-").await.unwrap();
            second.write_all(b"stream").await.unwrap();
            second.finish().await.unwrap();
        };
        tokio::join!(first_write, second_write);

        let mut received = HashMap::new();
        for _ in 0..2 {
            let mut stream = server.accept_uni().await.unwrap();
            let id = stream.stream_id();
            received.insert(id, read_to_end(&mut stream).await.unwrap());
        }
        assert_eq!(received.get(&first_id).unwrap(), b"first-stream");
        assert_eq!(received.get(&second_id).unwrap(), b"second-stream");
    }
}
