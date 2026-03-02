use std::fmt;
use std::io;
use std::net::AddrParseError;
use std::sync::mpsc;
use std::sync::mpsc::RecvTimeoutError;

/// Errores producidos al parsear un mensaje DCEP OPEN.
#[derive(Debug)]
pub enum DcepError {
    /// El paquete tiene menos de 12 bytes.
    TooShort,
    /// El primer byte no corresponde al tipo de mensaje esperado.
    InvalidMessageType {
        /// Tipo encontrado en el paquete.
        found: u8,
        /// Tipo esperado según la configuración.
        expected: u8,
    },
    /// Los campos de longitud de label o protocolo exceden el tamaño del paquete.
    InvalidLengths,
}

/// Errores producidos durante la inicialización o comunicación del manejador de archivos.
#[derive(Debug)]
pub enum FileHandlerError<T> {
    /// El canal hacia el hilo de red está cerrado.
    SendChannelClosed(T),
    /// El canal desde el hilo de red está cerrado.
    ReceiveChannelClosed,
    /// Se recibió un evento inesperado en el canal de respuesta.
    UnexpectedEvent(T),
    /// Falló la inicialización del manejador.
    InitializationFailed(String),
}

/// Errores producidos durante la transferencia de un archivo saliente.
#[derive(Debug)]
pub enum FileTransferError {
    /// El canal de red está cerrado y no se pudo enviar el chunk.
    ChannelSendError,
    /// Error de lectura o escritura en disco.
    IoError(std::io::Error),
    /// La ventana de envío fue cerrada antes de recibir confirmación.
    WindowClosed,
    /// El canal de cancelación fue cerrado inesperadamente.
    StopChannelClosed,
}

impl<T> fmt::Display for FileHandlerError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileHandlerError::SendChannelClosed(_) => {
                write!(f, "network thread is not available (send channel closed)")
            }
            FileHandlerError::ReceiveChannelClosed => {
                write!(
                    f,
                    "network thread is not available (receive channel closed)"
                )
            }
            FileHandlerError::UnexpectedEvent(_) => {
                write!(f, "received unexpected event from network thread")
            }
            FileHandlerError::InitializationFailed(msg) => {
                write!(f, "failed to initialize connection: {}", msg)
            }
        }
    }
}
impl<T: fmt::Debug> std::error::Error for FileHandlerError<T> {}

impl<T> From<mpsc::RecvError> for FileHandlerError<T> {
    fn from(_: mpsc::RecvError) -> Self {
        FileHandlerError::ReceiveChannelClosed
    }
}

impl<T> From<AddrParseError> for FileHandlerError<T> {
    fn from(err: AddrParseError) -> Self {
        FileHandlerError::InitializationFailed(err.to_string())
    }
}

impl<T> From<io::Error> for FileHandlerError<T> {
    fn from(err: io::Error) -> Self {
        FileHandlerError::InitializationFailed(err.to_string())
    }
}

impl<T> From<sctp_proto::Error> for FileHandlerError<T> {
    fn from(err: sctp_proto::Error) -> Self {
        FileHandlerError::InitializationFailed(err.to_string())
    }
}

impl<T> From<mpsc::SendError<T>> for FileHandlerError<()> {
    fn from(_: mpsc::SendError<T>) -> Self {
        FileHandlerError::SendChannelClosed(())
    }
}

impl<T> From<RecvTimeoutError> for FileHandlerError<T> {
    fn from(err: RecvTimeoutError) -> Self {
        match err {
            RecvTimeoutError::Timeout => {
                FileHandlerError::InitializationFailed("operation timed out".to_string())
            }
            RecvTimeoutError::Disconnected => FileHandlerError::ReceiveChannelClosed,
        }
    }
}
