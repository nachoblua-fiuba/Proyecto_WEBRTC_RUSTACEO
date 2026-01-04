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
    offset: usize,
}

impl PendingWrite {
    pub fn stream_id(&self) -> u16 {
        self.stream_id
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    /// Devuelve el slice pendiente de escribir
    pub fn remaining(&self) -> &[u8] {
        &self.data[self.offset..]
    }

    /// Bytes restantes por escribir
    pub fn remaining_len(&self) -> usize {
        self.data.len().saturating_sub(self.offset)
    }

    pub fn advance(&mut self, written: usize) {
        self.offset += written;
    }

    pub fn is_complete(&self) -> bool {
        self.offset >= self.data.len()
    }

    pub fn new(stream_id: u16, data: Vec<u8>) -> Self {
        Self {
            stream_id,
            data,
            offset: 0,
        }
    }

    pub fn new_with_offset(
        stream_id: u16,
        data: Vec<u8>,
        offset: usize,
    ) -> Self {
        Self {
            stream_id,
            data,
            offset,
        }
    }

}