//! Client-side gRPC TLS / mTLS connector built on `rustls` (`ring`) and `tokio-rustls`.

use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tonic::transport::{Channel, Endpoint, Uri};

use crate::config::WorkerTlsConfig;
use crate::error::WorkerError;

/// Connects a Tonic gRPC `Channel` using plaintext or TLS/mTLS depending on `tls` and URL scheme.
pub(crate) async fn connect_grpc_channel(
    server_addr: &str,
    tls: Option<&WorkerTlsConfig>,
    connect_timeout: Duration,
) -> Result<Channel, WorkerError> {
    let use_tls = tls.is_some()
        || server_addr
            .trim()
            .to_ascii_lowercase()
            .starts_with("https://");
    let endpoint = Endpoint::from_shared(server_addr.to_string())
        .map_err(|e| WorkerError::InvalidConfig(format!("invalid server_addr: {e}")))?
        .connect_timeout(connect_timeout);

    if !use_tls {
        return Ok(endpoint.connect().await?);
    }

    let client_config = build_client_tls_config(tls)?;
    let connector = TlsConnector::from(Arc::new(client_config));
    let domain_override = tls.and_then(|t| t.domain_name.clone());

    let channel = endpoint
        .connect_with_connector(tower::service_fn(move |uri: Uri| {
            let connector = connector.clone();
            let domain_override = domain_override.clone();
            async move {
                let host = uri.host().ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing gRPC host")
                })?;
                let port = uri.port_u16().unwrap_or(443);
                let tcp = TcpStream::connect((host, port)).await?;
                let server_name_str = domain_override.as_deref().unwrap_or(host).to_string();
                let server_name = ServerName::try_from(server_name_str).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid TLS server name: {e}"),
                    )
                })?;
                let tls_stream = connector.connect(server_name, tcp).await?;
                Ok::<_, std::io::Error>(TokioIo::new(tls_stream))
            }
        }))
        .await?;

    Ok(channel)
}

pub(crate) fn build_client_tls_config(
    tls: Option<&WorkerTlsConfig>,
) -> Result<ClientConfig, WorkerError> {
    let mut roots = RootCertStore::empty();
    if let Some(ca_path) = tls.and_then(|t| t.ca_cert_path.as_deref()) {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
            .map_err(|e| {
                WorkerError::InvalidConfig(format!("failed to read CA cert `{ca_path}`: {e}"))
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                WorkerError::InvalidConfig(format!("failed to parse CA cert `{ca_path}`: {e}"))
            })?;
        if certs.is_empty() {
            return Err(WorkerError::InvalidConfig(format!(
                "no certificates found in CA file `{ca_path}`"
            )));
        }
        for cert in certs {
            roots.add(cert).map_err(|e| {
                WorkerError::InvalidConfig(format!("invalid CA certificate `{ca_path}`: {e}"))
            })?;
        }
    }

    // Use the `ring` CryptoProvider already locked in Cargo.lock (avoids native aws-lc-sys build).
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| WorkerError::InvalidConfig(format!("TLS protocol init failed: {e}")))?
        .with_root_certificates(roots);

    let mut cfg = match tls.and_then(|t| {
        t.client_cert_path
            .as_deref()
            .zip(t.client_key_path.as_deref())
    }) {
        Some((cert_path, key_path)) => {
            let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
                .map_err(|e| {
                    WorkerError::InvalidConfig(format!(
                        "failed to read client cert `{cert_path}`: {e}"
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    WorkerError::InvalidConfig(format!(
                        "failed to parse client cert `{cert_path}`: {e}"
                    ))
                })?;
            let key = PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
                WorkerError::InvalidConfig(format!("failed to load client key `{key_path}`: {e}"))
            })?;
            builder.with_client_auth_cert(certs, key).map_err(|e| {
                WorkerError::InvalidConfig(format!("invalid client TLS cert/key pair: {e}"))
            })?
        }
        None => builder.with_no_client_auth(),
    };

    cfg.alpn_protocols = vec![b"h2".to_vec()];
    Ok(cfg)
}
