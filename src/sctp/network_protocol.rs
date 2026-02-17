use crate::sctp::errors::FileHandlerError;
use std::sync::mpsc::Sender;

#[derive(Debug)]
pub enum NetworkCommand {
    /// Abrir un nuevo stream SCTP
    OpenStream {
        response_tx: Sender<Result<u16, FileHandlerError<()>>>,
    },

    /// Escribir datos en un stream existente
    WriteStream {
        stream_id: u16,
        data: Vec<u8>,
    },
    
    /// Cerrar un stream específico
    CloseStream {
        stream_id: u16,
    },
    
    /// Cerrar toda la asociación SCTP
    Shutdown,
}
