use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{DigitallySignedStruct, Error as TlsError, RootCertStore, SignatureScheme};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Upstream TLS / mTLS configuration for connecting to `https://` gRPC servers.
#[derive(Debug, Clone, Default)]
pub struct UpstreamTlsConfig {
    pub ca_cert_path: Option<PathBuf>,
    pub insecure: bool,
    pub sni_override: Option<String>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
}

/// Listener TLS / mTLS configuration for terminating HTTP/2 TLS on the proxy.
#[derive(Debug, Clone)]
pub struct ListenerTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub client_ca_path: Option<PathBuf>,
}

#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Loads one or more PEM-encoded X.509 certificates from a file.
pub fn load_certs_from_pem(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let iter = CertificateDer::pem_file_iter(path).map_err(|e| {
        format!(
            "failed to read PEM certificates from {}: {e}",
            path.display()
        )
    })?;
    let mut certs = Vec::new();
    for item in iter {
        let cert =
            item.map_err(|e| format!("invalid PEM certificate in {}: {e}", path.display()))?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(format!("no certificates found in {}", path.display()));
    }
    Ok(certs)
}

/// Loads a PEM-encoded private key from a file.
pub fn load_private_key_from_pem(path: &Path) -> Result<PrivateKeyDer<'static>, String> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|e| format!("failed to read private key from {}: {e}", path.display()))
}

/// Builds a `tokio_rustls::TlsConnector` configured with `ALPN: h2`.
pub fn build_tls_connector(cfg: &UpstreamTlsConfig) -> Result<TlsConnector, String> {
    let provider = crypto_provider();
    let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol version config error: {e}"))?;

    let wants_client_auth = cfg.client_cert_path.is_some() || cfg.client_key_path.is_some();

    let mut client_config = if cfg.insecure {
        let dangerous = builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification { provider }));
        if wants_client_auth {
            let (certs, key) = load_client_identity(cfg)?;
            dangerous
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("upstream mTLS client cert error: {e}"))?
        } else {
            dangerous.with_no_client_auth()
        }
    } else {
        let mut root_store = RootCertStore::empty();
        if let Some(ref ca_path) = cfg.ca_cert_path {
            let ca_certs = load_certs_from_pem(ca_path)?;
            for cert in ca_certs {
                root_store
                    .add(cert)
                    .map_err(|e| format!("failed to add upstream CA cert: {e}"))?;
            }
        } else {
            root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        }

        let with_roots = builder.with_root_certificates(root_store);
        if wants_client_auth {
            let (certs, key) = load_client_identity(cfg)?;
            with_roots
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("upstream mTLS client cert error: {e}"))?
        } else {
            with_roots.with_no_client_auth()
        }
    };

    client_config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsConnector::from(Arc::new(client_config)))
}

fn load_client_identity(
    cfg: &UpstreamTlsConfig,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
    let cert_path = cfg
        .client_cert_path
        .as_deref()
        .ok_or_else(|| "upstream client key provided without --upstream-cert".to_owned())?;
    let key_path = cfg
        .client_key_path
        .as_deref()
        .ok_or_else(|| "upstream client cert provided without --upstream-key".to_owned())?;
    Ok((
        load_certs_from_pem(cert_path)?,
        load_private_key_from_pem(key_path)?,
    ))
}

/// Builds a `tokio_rustls::TlsAcceptor` configured with `ALPN: h2` and optional mTLS client CA verification.
pub fn build_tls_acceptor(cfg: &ListenerTlsConfig) -> Result<TlsAcceptor, String> {
    let provider = crypto_provider();
    let certs = load_certs_from_pem(&cfg.cert_path)?;
    let key = load_private_key_from_pem(&cfg.key_path)?;

    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("listener TLS protocol config error: {e}"))?;

    let mut server_config = if let Some(ref client_ca_path) = cfg.client_ca_path {
        let mut client_roots = RootCertStore::empty();
        for cert in load_certs_from_pem(client_ca_path)? {
            client_roots
                .add(cert)
                .map_err(|e| format!("failed to add client CA cert: {e}"))?;
        }
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(client_roots), provider)
                .build()
                .map_err(|e| format!("failed to build mTLS client verifier: {e}"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| format!("invalid listener TLS cert/key: {e}"))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| format!("invalid listener TLS cert/key: {e}"))?
    };

    server_config.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

#[derive(Debug)]
struct NoCertificateVerification {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}
