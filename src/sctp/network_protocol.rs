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


pub struct PendingWrite {
    stream_id: u16,
    data: Vec<u8>,
    offset: usize,  // Cuántos bytes ya se escribieron
}

impl PendingWrite {
    pub fn new_single(stream_id: u16, data: Vec<u8>) -> Self {
        Self {
            stream_id,
            data,
            offset: 0,
        }
    }

    pub fn new_partial(stream_id: u16, data: Vec<u8>, offset: usize) -> Self {
        Self {
            stream_id,
            data,
            offset,
        }
    }

    pub fn stream_id(&self) -> u16 {
        self.stream_id
    }

    pub fn remaining(&self) -> &[u8] {
        &self.data[self.offset..]
    }

    pub fn advance(&mut self, n: usize) {
        self.offset += n;
    }

    pub fn is_done(&self) -> bool {
        self.offset >= self.data.len()
    }
}
