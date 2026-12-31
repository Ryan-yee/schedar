//! Networking and OS signal helpers for the `schedar` runtime binaries.

#[cfg(feature = "server")]
mod server_net {
    use std::io;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use futures::stream::Stream;
    use tokio::net::{TcpListener, TcpStream};

    /// Minimal `Stream` wrapper over `tokio::net::TcpListener` for Tonic's `serve_with_incoming_shutdown`.
    pub struct TcpListenerStream {
        pub inner: TcpListener,
    }

    impl Stream for TcpListenerStream {
        type Item = io::Result<TcpStream>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.inner.poll_accept(cx) {
                Poll::Ready(Ok((stream, _addr))) => Poll::Ready(Some(Ok(stream))),
                Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    /// Converts wildcard bind addresses (`0.0.0.0` / `::`) to `127.0.0.1` for local loopback clients.
    pub fn normalize_loopback_addr(addr: SocketAddr) -> String {
        if addr.ip().is_unspecified() {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), addr.port()).to_string()
        } else {
            addr.to_string()
        }
    }
}

#[cfg(feature = "server")]
pub use server_net::{normalize_loopback_addr, TcpListenerStream};

/// Waits for `Ctrl-C` or (on Unix) `SIGTERM`. Falls back to `Ctrl-C` if installing `SIGTERM` fails.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to install SIGTERM handler; listening for Ctrl-C only");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;

    #[test]
    fn normalize_loopback_replaces_wildcard_ips() {
        assert_eq!(
            normalize_loopback_addr("0.0.0.0:50051".parse().unwrap()),
            "127.0.0.1:50051"
        );
        assert_eq!(
            normalize_loopback_addr("[::]:50051".parse().unwrap()),
            "127.0.0.1:50051"
        );
        assert_eq!(
            normalize_loopback_addr("127.0.0.1:50051".parse().unwrap()),
            "127.0.0.1:50051"
        );
        assert_eq!(
            normalize_loopback_addr("[::1]:50051".parse().unwrap()),
            "[::1]:50051"
        );
        assert_eq!(
            normalize_loopback_addr("10.0.0.5:50051".parse().unwrap()),
            "10.0.0.5:50051"
        );
    }
}
