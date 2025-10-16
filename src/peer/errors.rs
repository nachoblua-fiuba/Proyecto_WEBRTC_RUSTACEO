use crate::ice::errors::IceError;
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
}

impl std::fmt::Display for PeerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PeerError::InvalidState(msg) => write!(f, "InvalidState: {}", msg),
            PeerError::SdpError(err) => write!(f, "{}", err),
            PeerError::ConnectionError(msg) => write!(f, "ConnectionError: {}", msg),
            PeerError::SignalingError(msg) => write!(f, "SignalingError: {}", msg),
            PeerError::GeneralError(msg) => write!(f, "GeneralError: {}", msg),
            PeerError::TransportNotConnected => write!(f, "Error: Transport not connected\n"),
            PeerError::IceError(err) => write!(f, "{}", err),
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
