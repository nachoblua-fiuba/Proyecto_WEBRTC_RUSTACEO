use rustls::{Certificate, PrivateKey, ServerConfig};
use rustls_pemfile::{certs, pkcs8_private_keys};
use std::fs::File;
use std::io::{BufReader, Error as IoError};
use std::sync::Arc;

#[derive(Debug)]
pub enum TlsConfigError {
    IoError(IoError),
    NoCertificates,
    NoPrivateKey,
    InvalidPrivateKey,
}

impl From<IoError> for TlsConfigError {
    fn from(err: IoError) -> Self {
        TlsConfigError::IoError(err)
    }
}

pub fn load_tls_config(
    cert_path: &str,
    key_path: &str,
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    // Cargar certificados
    let cert_file = File::open(cert_path)?;
    let mut cert_reader = BufReader::new(cert_file);
    let cert_chain = certs(&mut cert_reader)
        .map_err(|_| TlsConfigError::NoCertificates)?
        .into_iter()
        .map(Certificate)
        .collect();

    // Cargar clave privada
    let key_file = File::open(key_path)?;
    let mut key_reader = BufReader::new(key_file);
    let mut keys = pkcs8_private_keys(&mut key_reader).map_err(|_| TlsConfigError::NoPrivateKey)?;

    if keys.is_empty() {
        return Err(TlsConfigError::NoPrivateKey);
    }

    let key = PrivateKey(keys.remove(0));

    // Configurar servidor TLS
    let config = ServerConfig::builder()
        .with_safe_defaults()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key)
        .map_err(|_| TlsConfigError::InvalidPrivateKey)?;

    Ok(Arc::new(config))
}
