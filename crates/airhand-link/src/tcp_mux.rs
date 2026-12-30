//! Multiplexed logical streams and datagrams over a single TCP connection.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes};
use tokio::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf,
};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::{Mutex as AsyncMutex, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const HEADER_LEN: usize = 9;
const MAX_FRAME_PAYLOAD: usize = 64 * 1024;
const ACCEPT_QUEUE: usize = 128;
const DATAGRAM_QUEUE: usize = 64;
const STREAM_QUEUE: usize = 16;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
static NEXT_CONNECTION_ID: AtomicUsize = AtomicUsize::new(1);

trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}

type BoxedIo = Box<dyn AsyncIo>;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    OpenUni = 0,
    Data = 1,
    Fin = 2,
    Datagram = 3,
    OpenBi = 4,
}

impl TryFrom<u8> for Kind {
    type Error = io::Error;

    fn try_from(value: u8) -> io::Result<Self> {
        match value {
            0 => Ok(Self::OpenUni),
            1 => Ok(Self::Data),
            2 => Ok(Self::Fin),
            3 => Ok(Self::Datagram),
            4 => Ok(Self::OpenBi),
            _ => Err(invalid_data("unknown frame kind")),
        }
    }
}

struct Frame {
    stream_id: u32,
    kind: Kind,
    payload: Bytes,
}

enum Outbound {
    Frame(Frame, Option<tokio::sync::oneshot::Sender<io::Result<()>>>),
    Barrier(tokio::sync::oneshot::Sender<io::Result<()>>),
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
    local_opened: bool,
    finished: bool,
}

struct Inner {
    writer: Arc<AsyncMutex<WriteHalf<BoxedIo>>>,
    outbound_tx: mpsc::UnboundedSender<Outbound>,
    next_stream_id: AtomicU32,
    bi_opened: AtomicBool,
    bi_accepted: AtomicBool,
    bi_recv: Mutex<Option<mpsc::Receiver<StreamEvent>>>,
    bi_open_tx: watch::Sender<bool>,
    accept_tx: mpsc::Sender<TcpRecvStream>,
    accept_rx: AsyncMutex<mpsc::Receiver<TcpRecvStream>>,
    datagram_send_tx: mpsc::Sender<Bytes>,
    datagram_tx: mpsc::Sender<Bytes>,
    datagram_rx: AsyncMutex<mpsc::Receiver<Bytes>>,
    streams: AsyncMutex<HashMap<u32, IncomingStream>>,
    closed_tx: watch::Sender<Option<CloseInfo>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    stable_id: usize,
    remote_address: Option<SocketAddr>,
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
                    return Err(invalid_data("OPEN_UNI cannot use stream_id 0"));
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
                            local_opened: false,
                            finished: false,
                        },
                    );
                }
                let stream = TcpRecvStream::new(frame.stream_id, rx, self.closed_tx.subscribe());
                self.accept_tx
                    .send(stream)
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "accept queue closed"))
            }
            Kind::OpenBi => {
                if frame.stream_id != 0 || !frame.payload.is_empty() {
                    return Err(invalid_data("OPEN_BI must have stream_id 0 and an empty payload"));
                }
                let mut streams = self.streams.lock().await;
                let stream = streams
                    .get_mut(&0)
                    .ok_or_else(|| invalid_data("missing bidirectional stream state"))?;
                if stream.opened {
                    return Err(invalid_data("duplicate OPEN_BI"));
                }
                stream.opened = true;
                self.bi_open_tx.send_replace(true);
                Ok(())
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
                    if (!stream.opened && !stream.local_opened) || stream.finished {
                        return Err(invalid_data("DATA for closed stream"));
                    }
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
                    if (!stream.opened && !stream.local_opened) || stream.finished {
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
        let stream = TcpStream::connect(addr).await?;
        let remote_address = stream.peer_addr()?;
        Ok(Self::from_stream_with_remote_addr(stream, remote_address))
    }

    pub fn from_stream<S>(stream: S) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::from_stream_inner(stream, None)
    }

    pub fn from_stream_with_remote_addr<S>(stream: S, remote_address: SocketAddr) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::from_stream_inner(stream, Some(remote_address))
    }

    fn from_stream_inner<S>(stream: S, remote_address: Option<SocketAddr>) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (reader, writer) = tokio::io::split(Box::new(stream) as BoxedIo);
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE);
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel();
        let (datagram_send_tx, mut datagram_send_rx) = mpsc::channel(DATAGRAM_QUEUE);
        let (datagram_tx, datagram_rx) = mpsc::channel(DATAGRAM_QUEUE);
        let (bi_tx, bi_rx) = mpsc::channel(STREAM_QUEUE);
        let mut streams = HashMap::new();
        streams.insert(
            0,
            IncomingStream {
                tx: bi_tx,
                opened: false,
                local_opened: false,
                finished: false,
            },
        );
        let (closed_tx, _) = watch::channel(None);
        let (bi_open_tx, _) = watch::channel(false);
        let inner = Arc::new(Inner {
            writer: Arc::new(AsyncMutex::new(writer)),
            outbound_tx,
            next_stream_id: AtomicU32::new(1),
            bi_opened: AtomicBool::new(false),
            bi_accepted: AtomicBool::new(false),
            bi_recv: Mutex::new(Some(bi_rx)),
            bi_open_tx,
            accept_tx,
            accept_rx: AsyncMutex::new(accept_rx),
            datagram_send_tx,
            datagram_tx,
            datagram_rx: AsyncMutex::new(datagram_rx),
            streams: AsyncMutex::new(streams),
            closed_tx,
            tasks: Mutex::new(Vec::new()),
            stable_id: NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed),
            remote_address,
        });

        let read_inner = inner.clone();
        let read_task = tokio::spawn(async move {
            if let Err(error) = read_loop(reader, &read_inner).await {
                read_inner.fail(error);
            }
        });

        let outbound_inner = inner.clone();
        let outbound_task = tokio::spawn(async move {
            while let Some(outbound) = outbound_rx.recv().await {
                match outbound {
                    Outbound::Frame(frame, ack) => {
                        if let Err(error) = outbound_inner.send_frame(frame).await {
                            if let Some(ack) = ack {
                                let _ = ack.send(Err(clone_io_error(&error)));
                            }
                            outbound_inner.fail(error);
                            return;
                        }
                        if let Some(ack) = ack {
                            let _ = ack.send(Ok(()));
                        }
                    }
                    Outbound::Barrier(ack) => {
                        let _ = ack.send(Ok(()));
                    }
                }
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
        inner.install_tasks(vec![read_task, outbound_task, datagram_task, heartbeat_task]);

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
        self.mark_bi_local_opened().await?;
        self.inner
            .send_frame(Frame {
                stream_id: 0,
                kind: Kind::OpenBi,
                payload: Bytes::new(),
            })
            .await?;
        Ok((
            TcpSendStream::new(0, self.inner.clone()),
            TcpRecvStream::new(0, recv, self.inner.closed_tx.subscribe()),
        ))
    }

    pub async fn accept_bi(&self) -> io::Result<(TcpSendStream, TcpRecvStream)> {
        if self
            .inner
            .bi_accepted
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(invalid_input("accept_bi may only be called once"));
        }
        let recv = self
            .inner
            .bi_recv
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| invalid_input("bidirectional receive stream already taken"))?;
        let mut opened = self.inner.bi_open_tx.subscribe();
        let mut closed = self.inner.closed_tx.subscribe();
        loop {
            if *opened.borrow_and_update() {
                break;
            }
            if let Some(error) = self.inner.closed_error() {
                return Err(error);
            }
            tokio::select! {
                result = opened.changed() => {
                    if result.is_err() {
                        return Err(self.inner.closed_error().unwrap_or_else(|| {
                            io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                        }));
                    }
                }
                _ = closed.changed() => {
                    return Err(self.inner.closed_error().unwrap_or_else(|| {
                        io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                    }));
                }
            }
        }
        self.mark_bi_local_opened().await?;
        Ok((
            TcpSendStream::new(0, self.inner.clone()),
            TcpRecvStream::new(0, recv, self.inner.closed_tx.subscribe()),
        ))
    }

    async fn mark_bi_local_opened(&self) -> io::Result<()> {
        let mut streams = self.inner.streams.lock().await;
        let stream = streams
            .get_mut(&0)
            .ok_or_else(|| invalid_data("missing bidirectional stream state"))?;
        stream.local_opened = true;
        Ok(())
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

    pub async fn closed(&self) -> io::Error {
        let mut closed = self.inner.closed_tx.subscribe();
        if let Some(error) = self.inner.closed_error() {
            return error;
        }
        let _ = closed.changed().await;
        self.inner.closed_error().unwrap_or_else(|| {
            io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
        })
    }

    pub fn stable_id(&self) -> usize {
        self.inner.stable_id
    }

    pub fn remote_address(&self) -> io::Result<SocketAddr> {
        self.inner
            .remote_address
            .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "remote address unavailable"))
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
    finished: bool,
    flush_rx: Option<tokio::sync::oneshot::Receiver<io::Result<()>>>,
    shutdown_rx: Option<tokio::sync::oneshot::Receiver<io::Result<()>>>,
    shutdown_complete: bool,
}

impl TcpSendStream {
    fn new(stream_id: u32, inner: Arc<Inner>) -> Self {
        Self {
            stream_id,
            inner,
            finished: false,
            flush_rx: None,
            shutdown_rx: None,
            shutdown_complete: false,
        }
    }

    pub fn stream_id(&self) -> u32 {
        self.stream_id
    }

    pub async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.finished {
            return Err(io::Error::new(io::ErrorKind::BrokenPipe, "stream is finished"));
        }
        for chunk in bytes.chunks(MAX_FRAME_PAYLOAD) {
            self.send_frame(Frame {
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
        self.send_frame(Frame {
                stream_id: self.stream_id,
                kind: Kind::Fin,
                payload: Bytes::new(),
            })
            .await?;
        self.shutdown_complete = true;
        Ok(())
    }

    pub(crate) fn finish_now(&mut self) -> io::Result<()> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.enqueue_frame(Frame {
            stream_id: self.stream_id,
            kind: Kind::Fin,
            payload: Bytes::new(),
        })
    }

    async fn send_frame(&self, frame: Frame) -> io::Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.inner
            .outbound_tx
            .send(Outbound::Frame(frame, Some(tx)))
            .map_err(|_| self.inner.closed_error().unwrap_or_else(outbound_closed))?;
        rx.await
            .unwrap_or_else(|_| Err(self.inner.closed_error().unwrap_or_else(outbound_closed)))
    }

    fn enqueue_frame(&self, frame: Frame) -> io::Result<()> {
        if let Some(error) = self.inner.closed_error() {
            return Err(error);
        }
        self.inner
            .outbound_tx
            .send(Outbound::Frame(frame, None))
            .map_err(|_| self.inner.closed_error().unwrap_or_else(outbound_closed))
    }
}

impl AsyncWrite for TcpSendStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        if this.finished {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream is finished",
            )));
        }
        if buffer.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let count = buffer.len().min(MAX_FRAME_PAYLOAD);
        let frame = Frame {
            stream_id: this.stream_id,
            kind: Kind::Data,
            payload: Bytes::copy_from_slice(&buffer[..count]),
        };
        match this.enqueue_frame(frame) {
            Ok(()) => Poll::Ready(Ok(count)),
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if let Some(error) = this.inner.closed_error() {
            return Poll::Ready(Err(error));
        }
        if this.flush_rx.is_none() {
            let (tx, rx) = tokio::sync::oneshot::channel();
            if let Err(error) = this.inner.outbound_tx.send(Outbound::Barrier(tx)) {
                return Poll::Ready(Err(this.inner.closed_error().unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, error.to_string())
                })));
            }
            this.flush_rx = Some(rx);
        }
        let result = match this.flush_rx.as_mut() {
            Some(rx) => poll_ack(rx, cx),
            None => Poll::Ready(Ok(())),
        };
        if result.is_ready() {
            this.flush_rx = None;
        }
        result
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if this.shutdown_complete {
            return Poll::Ready(Ok(()));
        }
        if let Some(error) = this.inner.closed_error() {
            return Poll::Ready(Err(error));
        }
        if this.shutdown_rx.is_none() {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let outbound = if this.finished {
                Outbound::Barrier(tx)
            } else {
                this.finished = true;
                Outbound::Frame(
                    Frame {
                        stream_id: this.stream_id,
                        kind: Kind::Fin,
                        payload: Bytes::new(),
                    },
                    Some(tx),
                )
            };
            if let Err(error) = this.inner.outbound_tx.send(outbound) {
                return Poll::Ready(Err(this.inner.closed_error().unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, error.to_string())
                })));
            }
            this.shutdown_rx = Some(rx);
        }
        let result = match this.shutdown_rx.as_mut() {
            Some(rx) => poll_ack(rx, cx),
            None => Poll::Ready(Ok(())),
        };
        if let Poll::Ready(Ok(())) = &result {
            this.shutdown_complete = true;
            this.shutdown_rx = None;
        }
        result
    }
}

impl Drop for TcpSendStream {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Err(error) = self.enqueue_frame(Frame {
            stream_id: self.stream_id,
            kind: Kind::Fin,
            payload: Bytes::new(),
        }) {
            self.inner.fail(error);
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

impl AsyncRead for TcpRecvStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        if buffer.remaining() == 0 || this.finished {
            return Poll::Ready(Ok(()));
        }
        if let Some(error) = closed_error(&this.closed) {
            return Poll::Ready(Err(error));
        }
        loop {
            if !this.current.is_empty() {
                let count = buffer.remaining().min(this.current.len());
                buffer.put_slice(&this.current[..count]);
                this.current.advance(count);
                return Poll::Ready(Ok(()));
            }
            match this.rx.poll_recv(cx) {
                Poll::Ready(Some(StreamEvent::Data(bytes))) => this.current = bytes,
                Poll::Ready(Some(StreamEvent::Fin)) => {
                    this.finished = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(None) => {
                    return Poll::Ready(Err(closed_error(&this.closed).unwrap_or_else(|| {
                        io::Error::new(io::ErrorKind::ConnectionAborted, "connection closed")
                    })));
                }
                Poll::Pending => {
                    let mut changed = Box::pin(this.closed.changed());
                    let result = changed.as_mut().poll(cx);
                    drop(changed);
                    if let Poll::Ready(result) = result {
                        let error = closed_error(&this.closed).unwrap_or_else(|| {
                            let message = if result.is_err() {
                                "connection closed"
                            } else {
                                "connection terminated"
                            };
                            io::Error::new(io::ErrorKind::ConnectionAborted, message)
                        });
                        return Poll::Ready(Err(error));
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

async fn read_loop(mut reader: ReadHalf<BoxedIo>, inner: &Arc<Inner>) -> io::Result<()> {
    loop {
        inner.dispatch(read_frame(&mut reader).await?).await?;
    }
}

async fn read_frame(reader: &mut ReadHalf<BoxedIo>) -> io::Result<Frame> {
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

fn poll_ack(
    rx: &mut tokio::sync::oneshot::Receiver<io::Result<()>>,
    cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    Pin::new(rx).poll(cx).map(|result| {
        result.unwrap_or_else(|_| Err(outbound_closed()))
    })
}

fn clone_io_error(error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), error.to_string())
}

fn outbound_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "outbound frame task closed")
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

    #[tokio::test]
    async fn accept_bi_receives_both_directions() {
        let (client, server) = pair().await;
        let (client_streams, server_streams) =
            tokio::join!(client.open_bi(), server.accept_bi());
        let (mut client_send, mut client_recv) = client_streams.unwrap();
        let (mut server_send, mut server_recv) = server_streams.unwrap();

        client_send.write_all(b"from client").await.unwrap();
        client_send.finish().await.unwrap();
        let mut client_msg = [0; 11];
        server_recv.read_exact(&mut client_msg).await.unwrap();
        assert_eq!(&client_msg, b"from client");
        assert_eq!(server_recv.read(&mut [0; 1]).await.unwrap(), 0);

        server_send.write_all(b"from server").await.unwrap();
        server_send.finish().await.unwrap();
        let mut server_msg = [0; 11];
        client_recv.read_exact(&mut server_msg).await.unwrap();
        assert_eq!(&server_msg, b"from server");
        assert_eq!(client_recv.read(&mut [0; 1]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn bidirectional_stream_can_exceed_64_mib() {
        const TOTAL: usize = 65 * 1024 * 1024;
        let (client, server) = pair().await;
        let (client_streams, server_streams) =
            tokio::join!(client.open_bi(), server.accept_bi());
        let (mut send, _) = client_streams.unwrap();
        let (_, mut recv) = server_streams.unwrap();
        let writer = tokio::spawn(async move {
            let chunk = vec![0x5a; MAX_FRAME_PAYLOAD];
            for _ in 0..TOTAL / MAX_FRAME_PAYLOAD {
                send.write_all(&chunk).await?;
            }
            send.finish().await
        });
        let reader = async move {
            let mut buffer = [0; 8192];
            let mut total = 0;
            loop {
                let count = recv.read(&mut buffer).await?;
                if count == 0 {
                    return io::Result::Ok(total);
                }
                total += count;
            }
        };
        let (written, received) = tokio::join!(writer, reader);
        written.unwrap().unwrap();
        assert_eq!(received.unwrap(), TOTAL);
    }

    #[tokio::test]
    async fn generic_async_io_supports_bidirectional_streams() {
        let (left, right) = tokio::io::duplex(64 * 1024);
        let client = TcpMuxConnection::from_stream(left);
        let server = TcpMuxConnection::from_stream(right);
        let (client_streams, server_streams) =
            tokio::join!(client.open_bi(), server.accept_bi());
        let (mut send, _) = client_streams.unwrap();
        let (_, mut recv) = server_streams.unwrap();
        send.write_all(b"duplex").await.unwrap();
        let mut message = [0; 6];
        recv.read_exact(&mut message).await.unwrap();
        assert_eq!(&message, b"duplex");
    }

    #[tokio::test]
    async fn closed_waits_while_connection_is_alive() {
        let (client, _server) = pair().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), client.closed())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn explicit_close_completes_closed_with_reason() {
        let (client, _server) = pair().await;
        let client = Arc::new(client);
        let waiting = {
            let client = client.clone();
            tokio::spawn(async move { client.closed().await })
        };

        tokio::task::yield_now().await;
        client.close();

        let error = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
        assert_eq!(error.to_string(), "connection closed");
    }

    #[tokio::test]
    async fn dropping_peer_completes_closed() {
        let (client, server) = pair().await;
        let waiting = tokio::spawn(async move { client.closed().await });

        tokio::task::yield_now().await;
        drop(server);

        let error = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }

    #[tokio::test]
    async fn stream_fin_and_drop_do_not_close_connection() {
        let (client, server) = pair().await;
        let mut send = client.open_uni().await.unwrap();
        send.write_all(b"done").await.unwrap();
        send.finish().await.unwrap();
        let mut recv = server.accept_uni().await.unwrap();
        assert_eq!(read_to_end(&mut recv).await.unwrap(), b"done");
        drop(send);
        drop(recv);

        drop(client.open_uni().await.unwrap());

        assert!(
            tokio::time::timeout(Duration::from_millis(30), server.closed())
                .await
                .is_err()
        );
    }
}
