use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use ed25519_dalek::{Signer, SigningKey};
use hkdf::Hkdf;
use pkcs8::{EncodePrivateKey, EncodePublicKey};
use rand::RngExt;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use sha2::Sha256;

pub const ENV_COOKIE: &str = "SYPHON_COOKIE";
pub const ENV_TOKEN: &str = "SYPHON_TOKEN";
pub const ENV_CLUSTER_COOKIE_ALIAS: &str = "SYPHON_CLUSTER_COOKIE";
pub const ENV_WINDOWD_TOKEN_ALIAS: &str = "SYPHON_WINDOWD_TOKEN";

const HKDF_SALT: &[u8] = b"syphon-cookie-tls-v1";
pub const MIN_COOKIE_LEN: usize = 8;

/// Install the pure-Rust `rustls-rustcrypto` provider as process default if not yet set.
/// Safe to call multiple times and 100% C-free for `x86_64-unknown-linux-musl` static builds.
pub fn ensure_crypto_provider() {
    let _ = CryptoProvider::install_default(rustls_rustcrypto::provider());
}

/// Resolve the shared cluster cookie from an explicit CLI argument, `SYPHON_COOKIE`,
/// `SYPHON_TOKEN`, or legacy `BT_*` fallback aliases.
pub fn resolve_cookie(explicit: Option<&str>) -> Option<String> {
    if let Some(val) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(val.to_string());
    }
    for key in [
        ENV_COOKIE,
        ENV_CLUSTER_COOKIE_ALIAS,
        ENV_TOKEN,
        ENV_WINDOWD_TOKEN_ALIAS,
        "BT_CLUSTER_COOKIE",
        "BT_WINDOWD_TOKEN",
    ] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// Short non-reversible hex fingerprint of a cookie safe for structured logs.
pub fn cookie_fingerprint(cookie: &str) -> String {
    let hk = Hkdf::<Sha256>::new(Some(HKDF_SALT), cookie.as_bytes());
    let mut out = [0u8; 6];
    hk.expand(b"cookie-log-fingerprint", &mut out)
        .expect("6-byte HKDF output is always valid");
    hex::encode(out)
}

/// Build a zero-file mutually-authenticated `rustls::ServerConfig` from a shared cluster cookie.
///
/// Clients without a valid certificate signed by the cookie-derived Ed25519 Root CA are rejected
/// during the TLS handshake before any HTTP bytes are parsed. Root hint subjects are scrubbed so
/// unauthenticated port scanners learn zero metadata during `CertificateRequest`.
pub fn server_config(cookie: &str) -> Result<ServerConfig> {
    validate_cookie(cookie)?;
    ensure_crypto_provider();

    let provider = Arc::new(rustls_rustcrypto::provider());
    let material = CookiePki::derive(cookie)?;
    let (leaf_cert, leaf_key) = material.issue_ephemeral_leaf()?;

    let mut roots = RootCertStore::empty();
    roots
        .add(material.ca_cert)
        .context("failed to register cookie-derived Root CA in server RootCertStore")?;

    let client_verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
            .clear_root_hint_subjects()
            .build()
            .context("failed to build cookie mTLS client verifier")?;

    let mut cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("invalid rustls protocol versions")?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(vec![leaf_cert], leaf_key)
        .context("failed to configure ephemeral server leaf certificate")?;

    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(cfg)
}

/// Build a zero-file mutually-authenticated `rustls::ClientConfig` from a shared cluster cookie.
///
/// Compatible directly with `reqwest::ClientBuilder::tls_backend_preconfigured(cfg)` and
/// `tokio_rustls::TlsConnector::from(Arc::new(cfg))`. Verifies the server certificate against the
/// cookie-derived Ed25519 Root CA without requiring per-IP SAN files, and presents an ephemeral
/// client certificate proving possession of the same cookie.
pub fn client_config(cookie: &str) -> Result<ClientConfig> {
    validate_cookie(cookie)?;
    ensure_crypto_provider();

    let provider = Arc::new(rustls_rustcrypto::provider());
    let material = CookiePki::derive(cookie)?;
    let (leaf_cert, leaf_key) = material.issue_ephemeral_leaf()?;

    let mut roots = RootCertStore::empty();
    roots
        .add(material.ca_cert)
        .context("failed to register cookie-derived Root CA in client RootCertStore")?;

    let server_verifier = Arc::new(CookieServerVerifier {
        roots: Arc::new(roots),
        provider: provider.clone(),
    });

    let mut cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("invalid rustls protocol versions")?
        .dangerous()
        .with_custom_certificate_verifier(server_verifier)
        .with_client_auth_cert(vec![leaf_cert], leaf_key)
        .context("failed to configure ephemeral client leaf certificate")?;

    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(cfg)
}

pub fn validate_cookie(cookie: &str) -> Result<()> {
    if cookie.trim().len() < MIN_COOKIE_LEN {
        bail!("cluster cookie must be at least {MIN_COOKIE_LEN} non-whitespace characters");
    }
    Ok(())
}

#[derive(Debug)]
struct CookieServerVerifier {
    roots: Arc<RootCertStore>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for CookieServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let parsed = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &parsed,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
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
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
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

struct CookiePki {
    ca_key: SigningKey,
    ca_subject_dn: Vec<u8>,
    ca_cert: CertificateDer<'static>,
}

impl CookiePki {
    fn derive(cookie: &str) -> Result<Self> {
        let hk = Hkdf::<Sha256>::new(Some(HKDF_SALT), cookie.as_bytes());
        let mut ca_seed = [0u8; 32];
        hk.expand(b"ed25519-root-ca-seed", &mut ca_seed)
            .map_err(|_| anyhow!("HKDF expand failed for ca_seed"))?;
        let mut ca_serial = [0u8; 16];
        hk.expand(b"ed25519-root-ca-serial", &mut ca_serial)
            .map_err(|_| anyhow!("HKDF expand failed for ca_serial"))?;

        let ca_key = SigningKey::from_bytes(&ca_seed);
        let ca_spki = ca_key
            .verifying_key()
            .to_public_key_der()
            .map_err(|e| anyhow!("failed to encode CA Ed25519 SPKI DER: {e}"))?;

        let ca_subject_dn =
            der_cn_name(&format!("syphon-cookie-ca-{}", cookie_fingerprint(cookie)));
        let ca_exts = build_ca_extensions();
        let ca_cert_bytes = sign_x509_v3(
            &ca_key,
            ca_serial,
            &ca_subject_dn,
            &ca_subject_dn,
            ca_spki.as_bytes(),
            &ca_exts,
        );

        Ok(Self {
            ca_key,
            ca_subject_dn,
            ca_cert: CertificateDer::from(ca_cert_bytes),
        })
    }

    fn issue_ephemeral_leaf(&self) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>)> {
        let mut rng = rand::rng();
        let mut leaf_seed = [0u8; 32];
        rng.fill(&mut leaf_seed);
        let mut leaf_serial = [0u8; 16];
        rng.fill(&mut leaf_serial);

        let leaf_key = SigningKey::from_bytes(&leaf_seed);
        let leaf_spki = leaf_key
            .verifying_key()
            .to_public_key_der()
            .map_err(|e| anyhow!("failed to encode leaf Ed25519 SPKI DER: {e}"))?;
        let leaf_pkcs8 = leaf_key
            .to_pkcs8_der()
            .map_err(|e| anyhow!("failed to encode leaf Ed25519 PKCS#8 DER: {e}"))?;

        let leaf_subject_dn =
            der_cn_name(&format!("syphon-node-{}", hex::encode(&leaf_serial[..6])));
        let leaf_exts = build_leaf_extensions();
        let cert_bytes = sign_x509_v3(
            &self.ca_key,
            leaf_serial,
            &self.ca_subject_dn,
            &leaf_subject_dn,
            leaf_spki.as_bytes(),
            &leaf_exts,
        );

        let cert = CertificateDer::from(cert_bytes);
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_pkcs8.as_bytes().to_vec()));
        Ok((cert, key))
    }
}

fn sign_x509_v3(
    issuer_key: &SigningKey,
    serial_raw: [u8; 16],
    issuer_dn: &[u8],
    subject_dn: &[u8],
    spki_der: &[u8],
    extensions_explicit: &[u8],
) -> Vec<u8> {
    // [0] EXPLICIT Version v3 (2)
    let version = der_tlv(0xa0, &[0x02, 0x01, 0x02]);
    let serial = der_positive_serial_16(serial_raw);
    let sig_alg = ed25519_alg_id();
    let validity = validity_2024_2049();

    let tbs = der_seq(&[
        &version,
        &serial,
        &sig_alg,
        issuer_dn,
        &validity,
        subject_dn,
        spki_der,
        extensions_explicit,
    ]);

    let sig = issuer_key.sign(&tbs);
    let sig_bits = der_bit_string(0, &sig.to_bytes());
    der_seq(&[&tbs, &sig_alg, &sig_bits])
}

fn build_ca_extensions() -> Vec<u8> {
    // BasicConstraints (2.5.29.19), critical=TRUE, cA=TRUE
    let bc_val = der_seq(&[&der_bool_true()]);
    let bc_ext = der_extension(&[0x55, 0x1d, 0x13], true, &bc_val);

    // KeyUsage (2.5.29.15), critical=TRUE, keyCertSign (bit 5 => 0x04 with 2 trailing unused bits)
    let ku_val = der_bit_string(2, &[0x04]);
    let ku_ext = der_extension(&[0x55, 0x1d, 0x0f], true, &ku_val);

    let ext_seq = der_seq(&[&bc_ext, &ku_ext]);
    der_tlv(0xa3, &ext_seq)
}

fn build_leaf_extensions() -> Vec<u8> {
    // BasicConstraints (2.5.29.19), critical=TRUE, cA=FALSE (omitted DEFAULT FALSE => empty SEQUENCE)
    let bc_val = der_seq(&[]);
    let bc_ext = der_extension(&[0x55, 0x1d, 0x13], true, &bc_val);

    // KeyUsage (2.5.29.15), critical=TRUE, digitalSignature (bit 0 => 0x80 with 7 trailing unused bits)
    let ku_val = der_bit_string(7, &[0x80]);
    let ku_ext = der_extension(&[0x55, 0x1d, 0x0f], true, &ku_val);

    // ExtendedKeyUsage (2.5.29.37): serverAuth (1.3.6.1.5.5.7.3.1) + clientAuth (1.3.6.1.5.5.7.3.2)
    let server_auth = der_oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01]);
    let client_auth = der_oid(&[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02]);
    let eku_val = der_seq(&[&server_auth, &client_auth]);
    let eku_ext = der_extension(&[0x55, 0x1d, 0x25], false, &eku_val);

    // SubjectAltName (2.5.29.17): DNS:syphon-broker.internal, DNS:syphon-windowd.internal, DNS:localhost, IP:127.0.0.1
    let dns_broker = der_tlv(0x82, b"syphon-broker.internal");
    let dns_windowd = der_tlv(0x82, b"syphon-windowd.internal");
    let dns_localhost = der_tlv(0x82, b"localhost");
    let ip_loopback = der_tlv(0x87, &[127, 0, 0, 1]);
    let san_val = der_seq(&[&dns_broker, &dns_windowd, &dns_localhost, &ip_loopback]);
    let san_ext = der_extension(&[0x55, 0x1d, 0x11], false, &san_val);

    let ext_seq = der_seq(&[&bc_ext, &ku_ext, &eku_ext, &san_ext]);
    der_tlv(0xa3, &ext_seq)
}

fn der_extension(oid_body: &[u8], critical: bool, inner_der: &[u8]) -> Vec<u8> {
    let oid = der_oid(oid_body);
    let octets = der_octet_string(inner_der);
    if critical {
        let crit = der_bool_true();
        der_seq(&[&oid, &crit, &octets])
    } else {
        der_seq(&[&oid, &octets])
    }
}

fn ed25519_alg_id() -> Vec<u8> {
    // RFC 8410 Ed25519 OID 1.3.101.112 (no parameters)
    let oid = der_oid(&[0x2b, 0x65, 0x70]);
    der_seq(&[&oid])
}

fn validity_2024_2049() -> Vec<u8> {
    let not_before = der_tlv(0x17, b"240101000000Z");
    let not_after = der_tlv(0x17, b"491231235959Z");
    der_seq(&[&not_before, &not_after])
}

fn der_cn_name(cn: &str) -> Vec<u8> {
    let cn_oid = der_oid(&[0x55, 0x04, 0x03]);
    let cn_val = der_tlv(0x0c, cn.as_bytes());
    let attr = der_seq(&[&cn_oid, &cn_val]);
    let rdn = der_tlv(0x31, &attr);
    der_seq(&[&rdn])
}

fn der_positive_serial_16(mut b: [u8; 16]) -> Vec<u8> {
    b[0] = (b[0] & 0x7f) | 0x01;
    der_tlv(0x02, &b)
}

fn der_oid(body: &[u8]) -> Vec<u8> {
    der_tlv(0x06, body)
}

fn der_bool_true() -> Vec<u8> {
    vec![0x01, 0x01, 0xff]
}

fn der_octet_string(body: &[u8]) -> Vec<u8> {
    der_tlv(0x04, body)
}

fn der_bit_string(unused_bits: u8, body: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + body.len());
    buf.push(unused_bits);
    buf.extend_from_slice(body);
    der_tlv(0x03, &buf)
}

fn der_seq(items: &[&[u8]]) -> Vec<u8> {
    let total: usize = items.iter().map(|s| s.len()).sum();
    let mut buf = Vec::with_capacity(total);
    for item in items {
        buf.extend_from_slice(item);
    }
    der_tlv(0x30, &buf)
}

fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
    let len = content.len();
    let mut out = Vec::with_capacity(1 + 4 + len);
    out.push(tag);
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xff {
        out.push(0x81);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0x82);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0x83);
        let b = (len as u32).to_be_bytes();
        out.extend_from_slice(&b[1..4]);
    }
    out.extend_from_slice(content);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookie_fingerprint_is_deterministic_and_distinct() {
        let fp1 = cookie_fingerprint("cluster-secret-cookie-aaaa");
        let fp2 = cookie_fingerprint("cluster-secret-cookie-aaaa");
        let fp3 = cookie_fingerprint("cluster-secret-cookie-bbbb");
        assert_eq!(fp1, fp2);
        assert_eq!(fp1.len(), 12);
        assert_ne!(fp1, fp3);
    }

    #[test]
    fn builds_valid_server_and_client_configs_with_ephemeral_leaves() {
        let s1 = server_config("cluster-secret-cookie-aaaa").unwrap();
        let c1 = client_config("cluster-secret-cookie-aaaa").unwrap();
        assert_eq!(s1.alpn_protocols, vec![b"http/1.1".to_vec()]);
        assert_eq!(c1.alpn_protocols, vec![b"http/1.1".to_vec()]);
    }
}
