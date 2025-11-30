use crate::ice_stun::errors::IceError;
use crate::protocol::errors::ProtocolError;
use crate::sdp::ErrorSDP;

#[derive(Debug)]
pub enum PeerError {
    /// Error relacionado con el estado del peer.
    InvalidState(String),

    /// Error proveniente del módulo SDP.
    SdpError(ErrorSDP),

    /// Error de conexión P2P (socket, remote_addr, etc.).
    ConnectionError(String),

    /// Error en el canal de señalización.
    SignalingError(String),

    /// Error genérico no especificado.
    GeneralError(String),

    TransportNotConnected,

    IceError(IceError),

    NoDataAvailable,
}

impl std::fmt::Display for PeerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PeerError::InvalidState(msg) => write!(f, "InvalidState: {msg}"),
            PeerError::SdpError(err) => write!(f, "{}", err),
            PeerError::ConnectionError(msg) => write!(f, "ConnectionError: {msg}"),
            PeerError::SignalingError(msg) => write!(f, "SignalingError: {msg}"),
            PeerError::GeneralError(msg) => write!(f, "GeneralError: {msg}"),
            PeerError::TransportNotConnected => writeln!(f, "Error: Transport not connected"),
            PeerError::IceError(err) => write!(f, "{err}"),
            PeerError::NoDataAvailable => writeln!(f, "Error: No Data Available"),
        }
    }
}

impl From<ErrorSDP> for PeerError {
    fn from(e: ErrorSDP) -> Self {
        PeerError::SdpError(e)
    }
}

impl From<IceError> for PeerError {
    fn from(e: IceError) -> Self {
        PeerError::IceError(e)
    }
}

impl From<ProtocolError> for PeerError {
    fn from(e: ProtocolError) -> Self {
        PeerError::SignalingError(e.to_string())
    }
}

impl From<std::io::ErrorKind> for PeerError {
    fn from(kind: std::io::ErrorKind) -> Self {
        match kind {
            std::io::ErrorKind::WouldBlock => PeerError::NoDataAvailable,
            _ => PeerError::ConnectionError(format!("IO error: {:?}", kind)),
        }
    }
}
