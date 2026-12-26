//! TLS settings shared by the S3 client and `sieve run` (docs/tls.md).
//! Internal: not part of the crate's stable interface.

use std::path::Path;
use std::sync::Arc;

use rustls::crypto::{aws_lc_rs, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

/// Key exchange: X25519MLKEM768 (hybrid post-quantum) where the other side
/// can, else P-384 before the 256-bit curves. That is the library's order,
/// and on purpose: since December 2026 the 256-bit curves are held to be
/// weaker than thought. It costs clients without the hybrid (OpenSSL before
/// 3.5) a second round trip and more CPU for each new connection.
fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

fn certs(file: &Path, pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, String> {
    let v: Vec<_> = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {e}", file.display()))?;
    if v.is_empty() {
        return Err(format!("{}: no certificate in it", file.display()));
    }
    Ok(v)
}

/// A client that accepts certificates signed by the authorities in
/// `ca_file` (PEM) and no others, or by the public ones without it.
pub fn client_config(ca_file: Option<&Path>) -> Result<Arc<ClientConfig>, String> {
    let mut roots = RootCertStore::empty();
    match ca_file {
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        Some(f) => {
            let pem = std::fs::read(f).map_err(|e| format!("{}: {e}", f.display()))?;
            for c in certs(f, &pem)? {
                roots.add(c).map_err(|e| format!("{}: {e}", f.display()))?;
            }
        }
    }
    let mut c = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    c.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(c))
}

/// A server that shows the certificate chain in `cert` and holds its key in
/// `key` (contents of PEM files; the paths are for messages).
pub fn server_config(cert: (&Path, &[u8]), key: (&Path, &[u8])) -> Result<ServerConfig, String> {
    let chain = certs(cert.0, cert.1)?;
    let k =
        PrivateKeyDer::from_pem_slice(key.1).map_err(|e| format!("{}: {e}", key.0.display()))?;
    let mut c = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        // Also checks that the key belongs to the certificate.
        .with_single_cert(chain, k)
        .map_err(|e| format!("{} with {}: {e}", cert.0.display(), key.0.display()))?;
    c.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::NamedGroup::{secp256r1, secp384r1, X25519, X25519MLKEM768};
    use rustls::{ClientConnection, NamedGroup, ServerConnection};

    /// What a client that can do `groups` agrees on with our server.
    fn agreed(groups: &[NamedGroup]) -> NamedGroup {
        let pair = rcgen::generate_simple_self_signed(vec!["x".to_string()]).unwrap();
        let (cert, key) = (pair.cert.pem(), pair.signing_key.serialize_pem());
        let f = Path::new("f");
        let server = server_config((f, cert.as_bytes()), (f, key.as_bytes())).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(pair.cert.der().clone()).unwrap();
        let all = aws_lc_rs::ALL_KX_GROUPS;
        let kx_groups = groups
            .iter()
            .map(|g| *all.iter().find(|k| k.name() == *g).unwrap())
            .collect();
        let client = ClientConfig::builder_with_provider(Arc::new(CryptoProvider {
            kx_groups,
            ..aws_lc_rs::default_provider()
        }))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        let mut c = ClientConnection::new(Arc::new(client), "x".try_into().unwrap()).unwrap();
        let mut s = ServerConnection::new(Arc::new(server)).unwrap();
        while c.is_handshaking() || s.is_handshaking() {
            let mut wire = Vec::new();
            c.write_tls(&mut wire).unwrap();
            s.read_tls(&mut &wire[..]).unwrap();
            s.process_new_packets().unwrap();
            wire.clear();
            s.write_tls(&mut wire).unwrap();
            c.read_tls(&mut &wire[..]).unwrap();
            c.process_new_packets().unwrap();
        }
        s.negotiated_key_exchange_group().unwrap().name()
    }

    #[test]
    fn post_quantum_if_possible_then_p384() {
        let new = [X25519MLKEM768, X25519, secp256r1, secp384r1];
        assert_eq!(agreed(&new), X25519MLKEM768);
        // As OpenSSL before 3.5 offers them.
        assert_eq!(agreed(&[X25519, secp256r1, secp384r1]), secp384r1);
        // Better than no connection.
        assert_eq!(agreed(&[X25519]), X25519);
    }
}
