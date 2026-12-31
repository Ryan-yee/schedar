//! Server-side gRPC TLS / mTLS acceptor built on `rustls` (`ring`) and `tokio-rustls`.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::{bail, Context as _, Result};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::server::Connected;

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TLS_ACCEPT_QUEUE_CAPACITY: usize = 128;

/// Server TLS / mTLS certificate configuration for the gRPC worker endpoint.
#[derive(Debug, Clone)]
pub struct GrpcTlsConfig {
    pub cert_path: String,
    pub key_path: String,
    /// When set, requires and verifies worker client certificates against this CA bundle (mTLS).
    pub client_ca_path: Option<String>,
}

/// Wrapper implementing Tonic's `Connected` trait for a `tokio-rustls` server stream.
pub struct TlsConnectedStream {
    inner: TlsStream<TcpStream>,
}

impl Connected for TlsConnectedStream {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

impl AsyncRead for TlsConnectedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TlsConnectedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Builds a `rustls` `TlsAcceptor` configured for HTTP/2 gRPC and optional mTLS client auth.
pub fn build_tls_acceptor(cfg: &GrpcTlsConfig) -> Result<TlsAcceptor> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cfg.cert_path)
        .with_context(|| format!("failed to read gRPC TLS cert `{}`", cfg.cert_path))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("failed to parse gRPC TLS cert `{}`", cfg.cert_path))?;
    if certs.is_empty() {
        bail!("no certificates found in gRPC TLS cert `{}`", cfg.cert_path);
    }

    let key = PrivateKeyDer::from_pem_file(&cfg.key_path)
        .with_context(|| format!("failed to load gRPC TLS key `{}`", cfg.key_path))?;

    // Use the `ring` CryptoProvider already locked in Cargo.lock (avoids native aws-lc-sys build).
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .context("failed to configure TLS protocol versions")?;

    let mut server_cfg = if let Some(ref ca_path) = cfg.client_ca_path {
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
            .with_context(|| format!("failed to read gRPC client CA `{ca_path}`"))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| format!("failed to parse gRPC client CA `{ca_path}`"))?;
        if ca_certs.is_empty() {
            bail!("no certificates found in gRPC client CA `{ca_path}`");
        }
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots
                .add(cert)
                .with_context(|| format!("invalid CA certificate in `{ca_path}`"))?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .context("failed to build mTLS client verifier")?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("invalid gRPC server TLS cert/key pair")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("invalid gRPC server TLS cert/key pair")?
    };

    server_cfg.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Spawns an accept loop wrapping incoming TCP connections in TLS/mTLS for Tonic.
pub fn spawn_tls_incoming(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    shutdown: CancellationToken,
) -> ReceiverStream<io::Result<TlsConnectedStream>> {
    let (tx, rx) = mpsc::channel::<io::Result<TlsConnectedStream>>(TLS_ACCEPT_QUEUE_CAPACITY);

    tokio::spawn(async move {
        loop {
            let tcp = tokio::select! {
                _ = shutdown.cancelled() => break,
                res = listener.accept() => match res {
                    Ok((stream, _peer)) => stream,
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to accept TCP connection for gRPC TLS");
                        continue;
                    }
                }
            };

            let acceptor = acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                    Ok(Ok(tls_stream)) => {
                        let _ = tx.send(Ok(TlsConnectedStream { inner: tls_stream })).await;
                    }
                    Ok(Err(err)) => {
                        tracing::debug!(error = %err, "gRPC TLS/mTLS handshake failed");
                    }
                    Err(_) => {
                        tracing::debug!("gRPC TLS/mTLS handshake timed out");
                    }
                }
            });
        }
    });

    ReceiverStream::new(rx)
}

#[cfg(all(test, feature = "worker"))]
mod tests {
    use std::process::Command;

    use super::*;
    use schedar_worker::WorkerTlsConfig;
    use tokio_stream::StreamExt;

    fn run_openssl(args: &[&str]) -> bool {
        Command::new("openssl")
            .args(args)
            .output()
            .is_ok_and(|o| o.status.success())
    }

    #[tokio::test]
    async fn mtls_handshake_accepts_valid_client_and_rejects_missing_cert() {
        let dir = tempfile::tempdir().unwrap();
        let p = |name: &str| dir.path().join(name).to_string_lossy().into_owned();

        // Skip gracefully when openssl CLI is unavailable.
        let ca_key = p("ca.key");
        let ca_crt = p("ca.crt");
        if !run_openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            &ca_key,
            "-out",
            &ca_crt,
            "-days",
            "1",
            "-subj",
            "/CN=schedar-test-ca",
        ]) {
            return;
        }

        let srv_key = p("server.key");
        let srv_csr = p("server.csr");
        let srv_crt = p("server.crt");
        let srv_ext = p("server.ext");
        std::fs::write(&srv_ext, "subjectAltName=DNS:localhost,IP:127.0.0.1\n").unwrap();
        assert!(run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            &srv_key,
            "-out",
            &srv_csr,
            "-subj",
            "/CN=localhost",
        ]));
        assert!(run_openssl(&[
            "x509",
            "-req",
            "-in",
            &srv_csr,
            "-CA",
            &ca_crt,
            "-CAkey",
            &ca_key,
            "-CAcreateserial",
            "-out",
            &srv_crt,
            "-days",
            "1",
            "-extfile",
            &srv_ext,
        ]));

        let cli_key = p("client.key");
        let cli_csr = p("client.csr");
        let cli_crt = p("client.crt");
        let cli_ext = p("client.ext");
        std::fs::write(
            &cli_ext,
            "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n",
        )
        .unwrap();
        assert!(run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            &cli_key,
            "-out",
            &cli_csr,
            "-subj",
            "/CN=worker-01",
        ]));
        assert!(run_openssl(&[
            "x509",
            "-req",
            "-in",
            &cli_csr,
            "-CA",
            &ca_crt,
            "-CAkey",
            &ca_key,
            "-CAcreateserial",
            "-out",
            &cli_crt,
            "-days",
            "1",
            "-extfile",
            &cli_ext,
        ]));

        let acceptor = build_tls_acceptor(&GrpcTlsConfig {
            cert_path: srv_crt,
            key_path: srv_key,
            client_ca_path: Some(ca_crt.clone()),
        })
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let mut incoming = spawn_tls_incoming(listener, acceptor, shutdown.clone());

        // Valid mTLS client succeeds.
        let valid_cfg = WorkerTlsConfig {
            ca_cert_path: Some(ca_crt.clone()),
            client_cert_path: Some(cli_crt),
            client_key_path: Some(cli_key),
            domain_name: Some("localhost".to_string()),
        };
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(valid_cfg.ca_cert_path.as_deref().unwrap())
            .unwrap()
            .map(Result::unwrap)
        {
            roots.add(cert).unwrap();
        }
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_certs: Vec<_> =
            CertificateDer::pem_file_iter(valid_cfg.client_cert_path.as_deref().unwrap())
                .unwrap()
                .map(Result::unwrap)
                .collect();
        let client_key =
            PrivateKeyDer::from_pem_file(valid_cfg.client_key_path.as_deref().unwrap()).unwrap();
        let mut valid_client = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(client_certs, client_key)
            .unwrap();
        valid_client.alpn_protocols = vec![b"h2".to_vec()];
        let connector = tokio_rustls::TlsConnector::from(Arc::new(valid_client));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let _stream = connector.connect(server_name.clone(), tcp).await.unwrap();
        let accepted = tokio::time::timeout(Duration::from_secs(3), incoming.next())
            .await
            .unwrap();
        assert!(accepted.is_some());

        // Client WITHOUT cert must be rejected by server mTLS verifier.
        let mut no_cert_client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        no_cert_client.alpn_protocols = vec![b"h2".to_vec()];
        let bad_connector = tokio_rustls::TlsConnector::from(Arc::new(no_cert_client));
        let tcp2 = TcpStream::connect(addr).await.unwrap();
        if let Ok(mut tls_stream) = bad_connector.connect(server_name, tcp2).await {
            use tokio::io::AsyncReadExt;
            let mut buf = [0u8; 1];
            let read_res = tls_stream.read(&mut buf).await;
            assert!(read_res.is_err() || matches!(read_res, Ok(0)));
        }

        shutdown.cancel();
    }
}
