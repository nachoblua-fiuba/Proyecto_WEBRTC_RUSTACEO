use crate::signaling_server::tls_config::TlsConfigError;
use crate::user_storage::errors::FileError;
use std::fmt;
use std::io;
use std::sync::mpsc;
use std::sync::{PoisonError};

#[derive(Debug)]
pub enum ServerError {
    /// Error al bindear el TcpListener
    TcpBindError(io::Error),
    /// Error al aceptar una conexión entrante
    TcpAcceptError(io::Error),
    /// Error de lectura/escritura en un socket
    TcpIoError(io::Error),
    /// Error al enviar un evento por el canal
    ChannelSendError(String),
    /// Error al recibir un evento por el canal
    ChannelRecvError(String),
    /// ID de cliente duplicado (raro, pero posible)
    ClientIdExists,
    /// Otro error genérico
    Other(String),
    FileError(FileError),
    TlsConfigError(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServerError::TcpBindError(e) => write!(f, "TCP bind error: {}", e),
            ServerError::TcpAcceptError(e) => write!(f, "TCP accept error: {}", e),
            ServerError::TcpIoError(e) => write!(f, "TCP I/O error: {}", e),
            ServerError::ChannelSendError(msg) => write!(f, "Channel send error: {}", msg),
            ServerError::ChannelRecvError(msg) => write!(f, "Channel receive error: {}", msg),
            ServerError::ClientIdExists => write!(f, "Client ID already exists"),
            ServerError::Other(msg) => write!(f, "Server error: {}", msg),
            ServerError::FileError(e) => write!(f, "File error: {}", e),
            ServerError::TlsConfigError(msg) => write!(f, "TLS config error: {}", msg),
        }
    }
}

impl From<io::Error> for ServerError {
    fn from(e: io::Error) -> Self {
        ServerError::TcpIoError(e)
    }
}

impl<T> From<mpsc::SendError<T>> for ServerError {
    fn from(e: mpsc::SendError<T>) -> Self {
        ServerError::ChannelSendError(format!("{}", e))
    }
}

impl From<FileError> for ServerError {
    fn from(e: FileError) -> Self {
        ServerError::FileError(e)
    }
}

impl From<TlsConfigError> for ServerError {
    fn from(e: TlsConfigError) -> Self {
        ServerError::TlsConfigError(format!("{:?}", e))
    }
}

impl From<rustls::Error> for ServerError {
    fn from(e: rustls::Error) -> Self {
        ServerError::Other(format!("TLS connection error: {:?}", e))
    }
}

impl<T> From<PoisonError<T>> for ServerError {
    fn from(e: PoisonError<T>) -> Self {
        ServerError::Other(format!("Lock poisoned: {}", e))
    }
}