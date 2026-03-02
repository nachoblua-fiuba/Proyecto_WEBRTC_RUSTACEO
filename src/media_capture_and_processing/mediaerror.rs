/// errores posibles en el procesamiento de media
#[derive(Debug)]
pub enum MediaError {
    /// error al capturar media
    CaptureError(String),
    /// error al codificar los datos de medios
    EncodingError(String),
    /// error al decodificar los datos de medios
    DecodingError(String),
    /// error al clonar los datos de medios
    CloningError(String),
    /// error al spawnear threads
    SpawnError(String),
    /// error por timeout
    TimeoutError(String),
    /// error de socket
    SocketError(String),
    /// error de canal
    ChannelError(String),
    /// error de lock
    LockError(String),
    /// error de criptografia
    CryptoError(String),
    /// error desconocido
    UnknownError(String),
}
