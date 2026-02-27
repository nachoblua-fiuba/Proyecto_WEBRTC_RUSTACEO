#[derive(Debug)]
pub enum MediaError {
    CaptureError(String),
    /// error al codificar los datos de medios
    EncodingError(String),
    /// error al decodificar los datos de medios
    DecodingError(String),
    /// error al clonar los datos de medios
    CloningError(String),
    /// error desconocido
    SpawnError(String),
    /// error al spawnear threads
    TimeoutError(String),

    SocketError(String),

    ChannelError(String),

    LockError(String),

    CryptoError(String),

    UnknownError(String),
}
