use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use quinn::{
    ClosedStream, ConnectionError, ReadError, ReadExactError, ReadToEndError, SendDatagramError,
    StoppedError, VarInt, WriteError,
};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::tcp_mux::{TcpMuxConnection, TcpRecvStream, TcpSendStream};

/// A connection that can carry QUIC or TCP-multiplexed streams.
pub enum LinkConn {
    Quic(quinn::Connection),
    Tcp(Arc<TcpMuxConnection>),
}

impl Clone for LinkConn {
    fn clone(&self) -> Self {
        match self {
            Self::Quic(conn) => Self::Quic(conn.clone()),
            Self::Tcp(conn) => Self::Tcp(conn.clone()),
        }
    }
}

/// Errors returned by connection-level operations.
#[derive(Debug, Error)]
pub enum LinkError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    QuicConnection(#[from] ConnectionError),
    #[error(transparent)]
    QuicDatagram(#[from] SendDatagramError),
}

pub type LinkConnError = LinkError;

impl LinkConn {
    pub async fn open_bi(&self) -> Result<(LinkSend, LinkRecv), LinkConnError> {
        match self {
            Self::Quic(conn) => {
                let (send, recv) = conn.open_bi().await?;
                Ok((LinkSend::Quic(send), LinkRecv::Quic(recv)))
            }
            Self::Tcp(conn) => {
                let (send, recv) = conn.open_bi().await?;
                Ok((LinkSend::Tcp(send), LinkRecv::Tcp(recv)))
            }
        }
    }

    pub async fn accept_bi(&self) -> Result<(LinkSend, LinkRecv), LinkConnError> {
        match self {
            Self::Quic(conn) => {
                let (send, recv) = conn.accept_bi().await?;
                Ok((LinkSend::Quic(send), LinkRecv::Quic(recv)))
            }
            Self::Tcp(conn) => {
                let (send, recv) = conn.accept_bi().await?;
                Ok((LinkSend::Tcp(send), LinkRecv::Tcp(recv)))
            }
        }
    }

    pub async fn open_uni(&self) -> Result<LinkSend, LinkConnError> {
        match self {
            Self::Quic(conn) => Ok(LinkSend::Quic(conn.open_uni().await?)),
            Self::Tcp(conn) => Ok(LinkSend::Tcp(conn.open_uni().await?)),
        }
    }

    pub async fn accept_uni(&self) -> Result<LinkRecv, LinkConnError> {
        match self {
            Self::Quic(conn) => Ok(LinkRecv::Quic(conn.accept_uni().await?)),
            Self::Tcp(conn) => Ok(LinkRecv::Tcp(conn.accept_uni().await?)),
        }
    }

    pub fn send_datagram(&self, data: Bytes) -> Result<(), LinkError> {
        match self {
            Self::Quic(conn) => conn.send_datagram(data)?,
            Self::Tcp(conn) => conn.send_datagram(data).into_result()?,
        }
        Ok(())
    }

    pub async fn send_datagram_wait(&self, bytes: Bytes) -> Result<(), LinkConnError> {
        match self {
            Self::Quic(conn) => conn.send_datagram_wait(bytes).await?,
            Self::Tcp(_) => return Err(unsupported("send_datagram_wait").into()),
        }
        Ok(())
    }

    pub fn datagram_send_buffer_space(&self) -> io::Result<usize> {
        match self {
            Self::Quic(conn) => Ok(conn.datagram_send_buffer_space()),
            Self::Tcp(_) => Ok(64 * 1024),
        }
    }

    pub fn read_datagram(&self) -> impl Future<Output = Result<Bytes, LinkConnError>> + '_ {
        async move {
            match self {
                Self::Quic(conn) => Ok(conn.read_datagram().await?),
                Self::Tcp(conn) => Ok(conn.recv_datagram().await?),
            }
        }
    }

    pub fn close(&self, error_code: VarInt, reason: &[u8]) {
        match self {
            Self::Quic(conn) => conn.close(error_code, reason),
            Self::Tcp(conn) => conn.close(),
        }
    }

    /// Resolves when the connection closes.
    pub async fn closed(&self) -> LinkConnError {
        match self {
            Self::Quic(conn) => LinkConnError::QuicConnection(conn.closed().await),
            Self::Tcp(conn) => LinkConnError::Io(conn.closed().await),
        }
    }

    pub fn close_reason(&self) -> io::Result<Option<ConnectionError>> {
        match self {
            Self::Quic(conn) => Ok(conn.close_reason()),
            Self::Tcp(_) => Ok(None),
        }
    }

    pub fn stable_id(&self) -> io::Result<usize> {
        match self {
            Self::Quic(conn) => Ok(conn.stable_id()),
            Self::Tcp(conn) => Ok(conn.stable_id()),
        }
    }

    pub fn remote_address(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Quic(conn) => Ok(conn.remote_address()),
            Self::Tcp(conn) => conn.remote_address(),
        }
    }

    pub fn as_quic(&self) -> Option<&quinn::Connection> {
        match self {
            Self::Quic(conn) => Some(conn),
            Self::Tcp(_) => None,
        }
    }
}

/// A stream's sending half.
pub enum LinkSend {
    Quic(quinn::SendStream),
    Tcp(TcpSendStream),
}

/// Errors returned by sending operations.
#[derive(Debug, Error)]
pub enum LinkSendError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    QuicWrite(#[from] WriteError),
    #[error(transparent)]
    QuicClosed(#[from] ClosedStream),
    #[error(transparent)]
    QuicStopped(#[from] StoppedError),
}

impl LinkSend {
    pub async fn write_all(&mut self, bytes: &[u8]) -> Result<(), LinkSendError> {
        match self {
            Self::Quic(send) => send.write_all(bytes).await?,
            Self::Tcp(send) => send.write_all(bytes).await?,
        }
        Ok(())
    }

    pub async fn write_chunk(&mut self, bytes: Bytes) -> Result<(), LinkSendError> {
        match self {
            Self::Quic(send) => send.write_chunk(bytes).await?,
            Self::Tcp(send) => send.write_all(&bytes).await?,
        }
        Ok(())
    }

    pub fn set_priority(&self, priority: i32) -> Result<(), LinkSendError> {
        match self {
            Self::Quic(send) => send.set_priority(priority)?,
            Self::Tcp(_) => {}
        }
        Ok(())
    }

    pub fn finish(&mut self) -> Result<(), LinkSendError> {
        match self {
            Self::Quic(send) => send.finish()?,
            Self::Tcp(send) => send.finish_now()?,
        }
        Ok(())
    }

    pub fn reset(&mut self, error_code: VarInt) -> Result<(), LinkSendError> {
        match self {
            Self::Quic(send) => send.reset(error_code)?,
            Self::Tcp(_) => return Err(unsupported("reset").into()),
        }
        Ok(())
    }

    pub async fn stopped(&self) -> Result<Option<VarInt>, LinkSendError> {
        match self {
            Self::Quic(send) => Ok(send.stopped().await?),
            Self::Tcp(_) => Err(unsupported("stopped").into()),
        }
    }

    pub fn as_quic(&mut self) -> Option<&mut quinn::SendStream> {
        match self {
            Self::Quic(send) => Some(send),
            Self::Tcp(_) => None,
        }
    }
}

impl AsyncWrite for LinkSend {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.as_mut().get_mut() {
            Self::Quic(send) => AsyncWrite::poll_write(Pin::new(send), cx, buffer),
            Self::Tcp(send) => AsyncWrite::poll_write(Pin::new(send), cx, buffer),
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Quic(send) => AsyncWrite::poll_flush(Pin::new(send), cx),
            Self::Tcp(send) => AsyncWrite::poll_flush(Pin::new(send), cx),
        }
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Quic(send) => AsyncWrite::poll_shutdown(Pin::new(send), cx),
            Self::Tcp(send) => AsyncWrite::poll_shutdown(Pin::new(send), cx),
        }
    }
}

/// A stream's receiving half.
pub enum LinkRecv {
    Quic(quinn::RecvStream),
    Tcp(TcpRecvStream),
}

impl AsyncRead for LinkRecv {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.as_mut().get_mut() {
            Self::Quic(recv) => Pin::new(recv).poll_read(cx, buffer),
            Self::Tcp(recv) => Pin::new(recv).poll_read(cx, buffer),
        }
    }
}

/// Errors returned by receiving operations.
#[derive(Debug, Error)]
pub enum LinkRecvError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    QuicRead(#[from] ReadError),
    #[error(transparent)]
    QuicReadExact(#[from] ReadExactError),
    #[error(transparent)]
    QuicReadToEnd(#[from] ReadToEndError),
    #[error(transparent)]
    QuicClosed(#[from] ClosedStream),
}

impl LinkRecv {
    pub async fn read(&mut self, buffer: &mut [u8]) -> Result<Option<usize>, LinkRecvError> {
        if buffer.is_empty() {
            return Ok(Some(0));
        }
        match self {
            Self::Quic(recv) => Ok(recv.read(buffer).await?),
            Self::Tcp(recv) => {
                let count = recv.read(buffer).await?;
                Ok((count != 0).then_some(count))
            }
        }
    }

    pub async fn read_exact(&mut self, buffer: &mut [u8]) -> Result<(), LinkRecvError> {
        match self {
            Self::Quic(recv) => recv.read_exact(buffer).await?,
            Self::Tcp(recv) => recv.read_exact(buffer).await?,
        }
        Ok(())
    }

    pub async fn read_to_end(&mut self, limit: usize) -> Result<Vec<u8>, LinkRecvError> {
        match self {
            Self::Quic(recv) => Ok(recv.read_to_end(limit).await?),
            Self::Tcp(recv) => {
                let mut data = Vec::new();
                let mut buffer = [0; 8192];
                loop {
                    let count = recv.read(&mut buffer).await?;
                    if count == 0 {
                        return Ok(data);
                    }
                    if data
                        .len()
                        .checked_add(count)
                        .filter(|len| *len <= limit)
                        .is_none()
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "stream exceeds read limit",
                        )
                        .into());
                    }
                    data.extend_from_slice(&buffer[..count]);
                }
            }
        }
    }

    pub fn stop(&mut self, error_code: VarInt) -> Result<(), LinkRecvError> {
        match self {
            Self::Quic(recv) => recv.stop(error_code)?,
            Self::Tcp(_) => return Err(unsupported("stop").into()),
        }
        Ok(())
    }

    pub fn as_quic(&mut self) -> Option<&mut quinn::RecvStream> {
        match self {
            Self::Quic(recv) => Some(recv),
            Self::Tcp(_) => None,
        }
    }
}

fn unsupported(operation: &'static str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("{operation} is not supported by the TCP transport"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tcp_mux::TcpMuxConnection;
    use std::sync::Arc;
    use tokio::net::TcpListener;

    async fn tcp_pair() -> (Arc<TcpMuxConnection>, Arc<TcpMuxConnection>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepting = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let client = Arc::new(TcpMuxConnection::connect(addr).await.unwrap());
        let server = Arc::new(TcpMuxConnection::from_stream(accepting.await.unwrap()));
        (client, server)
    }

    #[tokio::test]
    async fn tcp_send_priority_is_ignored_and_stream_still_works() {
        let (client, server) = tcp_pair().await;
        let mut send = LinkSend::Tcp(client.open_uni().await.unwrap());
        send.set_priority(3).unwrap();
        send.write_all(b"payload").await.unwrap();
        send.finish().unwrap();

        let mut recv = server.accept_uni().await.unwrap();
        let mut payload = [0; 7];
        recv.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"payload");
    }

    #[tokio::test]
    async fn tcp_datagram_send_buffer_space_is_available() {
        let (client, _server) = tcp_pair().await;
        let conn = LinkConn::Tcp(client);

        assert_eq!(conn.datagram_send_buffer_space().unwrap(), 64 * 1024);
    }
}
