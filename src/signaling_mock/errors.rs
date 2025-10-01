/// Enum para representar los posibles errores del servidor y del main
#[derive(Debug)]
pub enum ServerError {
    /// Error de entrada/salida (IO), por ejemplo en lectura/escritura de sockets
    Io(std::io::Error),
    /// Error al decodificar o codificar mensajes del protocolo
    Protocol(String),
    /// Error de conexión (por ejemplo, conexión cerrada, peer no disponible)
    Connection(String),
    /// Error de parsing de datos
    Parse(String),
    /// Error por falta de campos o datos inesperados
    MissingField(&'static str),
    /// Error genérico
    Other(String),
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerError::Io(e) => write!(f, "IO error: {}", e),
            ServerError::Protocol(msg) => write!(f, "Protocol error: {}", msg),
            ServerError::Connection(msg) => write!(f, "Connection error: {}", msg),
            ServerError::Parse(msg) => write!(f, "Parse error: {}", msg),
            ServerError::MissingField(field) => write!(f, "Missing field: {}", field),
            ServerError::Other(msg) => write!(f, "Other error: {}", msg),
        }
    }
}

impl std::error::Error for ServerError {}

/// Implementación para conversión automática desde std::io::Error
impl From<std::io::Error> for ServerError {
    fn from(e: std::io::Error) -> Self {
        ServerError::Io(e)
    }
}
