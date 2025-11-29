use rustls::{ClientConfig, RootCertStore};
use rustls_pemfile::certs;
use std::fs::File;
use std::io::{BufReader, Error as IoError};
use std::sync::Arc;
use crate::logger::logger::SimpleLogger;

#[derive(Debug)]
pub enum TlsConfigError {
    IoError(IoError),
    NoCertificates,
    InvalidCertificate,
}

impl From<IoError> for TlsConfigError {
    fn from(err: IoError) -> Self {
        TlsConfigError::IoError(err)
    }
}

impl std::fmt::Display for TlsConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TlsConfigError::IoError(e) => write!(f, "Error de IO: {}", e),
            TlsConfigError::NoCertificates => write!(f, "No se encontraron certificados"),
            TlsConfigError::InvalidCertificate => write!(f, "Certificado inválido"),
        }
    }
}

impl std::error::Error for TlsConfigError {}

/// Carga la configuración TLS del cliente con el certificado raíz (CA)
pub fn load_tls_config(ca_cert_path: &str) -> Result<Arc<ClientConfig>, TlsConfigError> {
    let logger = SimpleLogger::new("TlsConfig", "peer.log");
    logger.info(&format!("Cargando configuración TLS desde: {}", ca_cert_path));
    let ca_file = File::open(ca_cert_path)?;
    let mut ca_reader = BufReader::new(ca_file);
    
    let ca_certs = certs(&mut ca_reader)
        .map_err(|e| {
            logger.error(&format!("Error parseando certificados: {:?}", e));
            TlsConfigError::NoCertificates
        })?;
    
    if ca_certs.is_empty() {
        logger.error("No se encontraron certificados en el archivo");
        return Err(TlsConfigError::NoCertificates);
    }
    
    logger.debug(&format!("Certificados cargados: {}", ca_certs.len()));


    // Crear store de certificados raíz
    let mut root_store = RootCertStore::empty();
    
    for cert in ca_certs {
        root_store.add(&rustls::Certificate(cert))
            .map_err(|_| TlsConfigError::InvalidCertificate)?;
    }

    // Configurar cliente TLS
    let config = ClientConfig::builder()
        .with_safe_defaults()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok(Arc::new(config))
}