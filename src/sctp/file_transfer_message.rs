use std::{path::PathBuf, sync::mpsc::Sender};
use crate::config::utils::load_u8_or_default;
use crate::sctp::errors::FileHandlerError;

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
pub enum FileTransferMessage {
    /// Metadata del archivo
    Metadata {
        filename: String,
        size: u64,
    },
    /// Chunk de datos del archivo
    Chunk {
        sequence: u64,
        data: Vec<u8>,
    },
    
    Accept { stream_id: u16 },
    Reject { stream_id: u16 },
    Cancel { stream_id: u16 },
    DeepAck { stream_id: u16 },
    ChunksReady { stream_id: u16 },
}

#[derive(Debug)]
pub enum UiEvent {
    TransferStarted {
        path: PathBuf,
        stream_id: u16,
    },
    TransferFailed {
        path: PathBuf,
    },
    TransferCanceled {
        path: PathBuf,
    },
    TransferCompleted {
        path: PathBuf,
        stream_id: u16,
    },

    SendFile {
        path: PathBuf,
    },
    CancelFile {
        stream_id: u16,
    },

    TransferRejected {
        path: PathBuf,
    },

    TransferReceived {
        file_name: String,
        size: usize,
        stream_id: u16,
        response_tx: Sender<UiEvent>,
    },

    TransferAccepted{
        path: PathBuf,
    },

    TransferRejectedWriter,

    TransferSending{
        path: PathBuf,
        stream_id: u16,
        total_size: u64,
        bytes_sent: u64,
    },

    TransferWaitingAccept {
        path: PathBuf,
    },
}

#[derive(Clone)]
pub struct FileMessageTypes {
    pub metadata: u8,
    pub chunk: u8,
    pub accept: u8,
    pub reject: u8,
    pub cancel: u8,
    pub ready: u8,
}

impl FileMessageTypes {
    pub fn load() -> Self {
        Self {
            metadata: load_u8_or_default("sctp", "file_message_type_metadata", 0x10),
            chunk:    load_u8_or_default("sctp", "file_message_type_chunk",    0x11),
            accept:   load_u8_or_default("sctp", "file_message_type_accept",   0x12),
            reject:   load_u8_or_default("sctp", "file_message_type_reject",   0x13),
            cancel:   load_u8_or_default("sctp", "file_message_type_cancel",   0x14),
            ready:    load_u8_or_default("sctp", "file_message_type_ready",   0x15),
        }
    }
}

#[derive(Debug)]
pub enum SendState {
    Opening,            // pedí open_stream
    WaitingDcepAck,     // mandé DCEP
    WaitingAccept,      // mandé metadata
    Sending,            // file_reader_thread activo
    Cancelled,
}