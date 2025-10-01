#[derive(Debug, PartialEq)]
pub enum PeerState {
    /// El peer está inactivo, sin videollamada iniciada.
    Idle,
    /// El peer está intentando conectarse a otra videollamada.
    Connecting,
    /// El peer está conectado exitosamente a la videollamada.
    Connected,
    /// Ocurrió un error en el peer, con descripción opcional.
    Error(String),
}
