use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// Upstream TLS client settings.
#[derive(Debug, Clone, Default)]
pub struct UpstreamTlsConfig {
    pub enabled: bool,
    pub sni: Option<String>,
    pub ca_cert: Option<PathBuf>,
    pub insecure_skip_verify: bool,
}

/// Downstream listener TLS server settings.
#[derive(Debug, Clone, Default)]
pub struct ListenerTlsConfig {
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
}

impl ListenerTlsConfig {
    pub fn is_enabled(&self) -> bool {
        self.cert_path.is_some() || self.key_path.is_some()
    }
}

#[allow(deprecated)]
fn tls_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn build_tls_connector(cfg: &UpstreamTlsConfig) -> Result<TlsConnector> {
    let provider = tls_crypto_provider();

    let client_cfg = if cfg.insecure_skip_verify {
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth()
    } else {
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(ref ca_path) = cfg.ca_cert {
            let certs = load_certs(ca_path)?;
            for c in certs {
                root_store
                    .add(c)
                    .with_context(|| format!("failed to add CA cert from {}", ca_path.display()))?;
            }
        }
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(root_store)
            .with_no_client_auth()
    };

    Ok(TlsConnector::from(Arc::new(client_cfg)))
}

pub fn build_tls_acceptor(cfg: &ListenerTlsConfig) -> Result<Option<TlsAcceptor>> {
    if !cfg.is_enabled() {
        return Ok(None);
    }
    let (Some(cert_path), Some(key_path)) = (&cfg.cert_path, &cfg.key_path) else {
        bail!("both --listen-tls-cert and --listen-tls-key must be provided together");
    };
    let certs = load_certs(cert_path)?;
    if certs.is_empty() {
        bail!("no certificates found in {}", cert_path.display());
    }
    let key = load_private_key(key_path)?;
    let provider = tls_crypto_provider();
    let server_cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("failed to build listener TLS server config")?;

    Ok(Some(TlsAcceptor::from(Arc::new(server_cfg))))
}

/// Derive a rustls [`ServerName`] from an explicit SNI or `host:port` upstream address.
pub fn resolve_server_name(
    upstream_addr: &str,
    sni_override: Option<&str>,
) -> Result<ServerName<'static>> {
    let host = if let Some(sni) = sni_override {
        sni.to_owned()
    } else {
        extract_host(upstream_addr)
    };
    ServerName::try_from(host.clone())
        .map_err(|_| anyhow::anyhow!("invalid TLS server name / SNI: '{host}'"))
}

fn extract_host(addr: &str) -> String {
    if let Some(rest) = addr.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return host.to_owned();
    }
    if let Some((host, _port)) = addr.rsplit_once(':') {
        return host.to_owned();
    }
    addr.to_owned()
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path)
        .with_context(|| format!("failed to open TLS certificate file {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let certs: Result<Vec<_>, _> = rustls_pemfile::certs(&mut reader).collect();
    certs.with_context(|| format!("failed to parse PEM certificates in {}", path.display()))
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path)
        .with_context(|| format!("failed to open TLS private key file {}", path.display()))?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .with_context(|| format!("failed to parse PEM private key in {}", path.display()))?
        .ok_or_else(|| anyhow::anyhow!("no private key found in {}", path.display()))
}

#[derive(Debug)]
struct NoCertificateVerification;

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}
