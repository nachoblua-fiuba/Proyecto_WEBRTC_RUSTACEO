use std::fmt;

#[derive(Debug)]
pub enum ProtocolError {
    DecodeError(String),

    EncodeError(String),

    UnknownMessageType(String),

    MissingField(&'static str),

    InvalidField(&'static str, String),

    Other(String),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProtocolError::DecodeError(e) => write!(f, "Failed to decode message: {}", e),
            ProtocolError::EncodeError(e) => write!(f, "Failed to encode message: {}", e),
            ProtocolError::UnknownMessageType(t) => write!(f, "Unknown message type: {}", t),
            ProtocolError::MissingField(fld) => write!(f, "Missing required field '{}'", fld),
            ProtocolError::InvalidField(fld, val) => {
                write!(f, "Invalid value for field '{}': {}", fld, val)
            }
            ProtocolError::Other(e) => write!(f, "Protocol error: {}", e),
        }
    }
}

impl std::error::Error for ProtocolError {}
