#[derive(Debug)]
pub enum MediaError {
    CaptureError(String),
    /// Error al codificar los datos de medios
    EncodingError(String),
    /// Error al decodificar los datos de medios
    DecodingError(String),
    /// Error al clonar los datos de medios
    CloningError(String),
    /// Error desconocido
    SpawnError(String),
    /// Error al spawnear threads
    TimeoutError(String),

    SocketError(String),

    ChannelError(String),

    LockError(String),

    CryptoError(String), 

    UnknownError(String),

}
