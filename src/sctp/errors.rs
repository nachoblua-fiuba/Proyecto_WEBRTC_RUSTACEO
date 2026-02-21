use std::fmt;
use std::io;
use std::net::AddrParseError;
use std::sync::mpsc;
use std::sync::mpsc::RecvTimeoutError;

#[derive(Debug)]
pub enum DcepError {
    TooShort,
    InvalidMessageType { found: u8, expected: u8 },
    InvalidLengths,
}

#[derive(Debug)]
pub enum FileHandlerError<T> {
    /// El canal hacia el network thread está cerrado
    SendChannelClosed(T),

    /// El canal desde el network thread está cerrado
    ReceiveChannelClosed,

    /// Se recibió un evento inesperado
    UnexpectedEvent(T),

    InitializationFailed(String),
}

#[derive(Debug)]
pub enum FileTransferError {
    ChannelSendError,
    IoError(std::io::Error),
    WindowClosed,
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
