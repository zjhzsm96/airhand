//! TLS wrappers for TCP mux connections.

use std::io;
#[cfg(feature = "client")]
use std::net::SocketAddr;

use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use crate::tcp_mux::TcpMuxConnection;

#[cfg(feature = "client")]
use std::sync::Arc;
#[cfg(feature = "client")]
use tokio_rustls::TlsConnector;

#[cfg(feature = "client")]
use crate::net::{Seen, build_rustls_client_config};
#[cfg(feature = "client")]
use crate::problem::Problem;

#[cfg(feature = "client")]
pub async fn connect_tls(
    server: &str,
    expected_fp: Option<[u8; 32]>,
    seen: Arc<Seen>,
) -> Result<(TcpMuxConnection, SocketAddr, [u8; 32]), Problem> {
    let (addrs, sni) =
        crate::net::resolve(server)
            .await
            .map_err(|e| Problem::ServerUnreachable {
                detail: format!("{e:#}"),
            })?;
    let server_name = rustls::pki_types::ServerName::try_from(sni.clone()).map_err(|e| {
        Problem::ServerUnreachable {
            detail: format!("invalid TLS server name {sni}: {e}"),
        }
    })?;
    let config = build_rustls_client_config(expected_fp, seen.clone()).map_err(|e| {
        Problem::ServerUnreachable {
            detail: format!("can't configure TLS: {e:#}"),
        }
    })?;
    let connector = TlsConnector::from(std::sync::Arc::new(config));
    let mut last_error = None;

    for addr in addrs {
        let stream = match TcpStream::connect(addr).await {
            Ok(stream) => stream,
            Err(e) => {
                last_error = Some(format!("can't connect to {addr}: {e}"));
                continue;
            }
        };
        let remote_addr = stream.peer_addr().map_err(|e| Problem::ServerUnreachable {
            detail: format!("can't read peer address for {addr}: {e}"),
        })?;
        match connector.connect(server_name.clone(), stream).await {
            Ok(tls_stream) => {
                let fp = seen
                    .fingerprint()
                    .ok_or_else(|| Problem::ServerUnreachable {
                        detail: format!("{addr} didn't present a certificate"),
                    })?;
                let conn = TcpMuxConnection::from_stream_with_remote_addr(tls_stream, remote_addr);
                return Ok((conn, remote_addr, fp));
            }
            Err(_e) if seen.mismatch() => return Err(Problem::CertMismatch),
            Err(e) => last_error = Some(format!("TLS handshake with {addr} failed: {e}")),
        }
    }

    Err(Problem::ServerUnreachable {
        detail: last_error.unwrap_or_else(|| format!("{server} has no usable IP address")),
    })
}

pub async fn accept_tls(stream: TcpStream, acceptor: TlsAcceptor) -> io::Result<TcpMuxConnection> {
    let remote_addr = stream.peer_addr()?;
    let tls_stream = acceptor
        .accept(stream)
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(TcpMuxConnection::from_stream_with_remote_addr(
        tls_stream,
        remote_addr,
    ))
}
