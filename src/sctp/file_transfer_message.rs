use std::{path::PathBuf, sync::mpsc::Sender};
use crate::config::utils::load_u8_or_default;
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

pub fn serialize_metadata(filename: &str, size: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    let msg_type = load_u8_or_default("sctp", "file_message_type_metadata", 0x10);
    buf.push(msg_type);

    let name_bytes = filename.as_bytes();
    let name_len = name_bytes.len() as u16;

    buf.extend_from_slice(&name_len.to_be_bytes());
    buf.extend_from_slice(name_bytes);
    buf.extend_from_slice(&size.to_be_bytes());

    buf
}

pub fn build_chunk_bytes(sequence: u64, data: &[u8]) -> Vec<u8> {
    let msg_type = load_u8_or_default(
        "sctp",
        "file_message_type_chunk",
        0x11,
    );

    let mut buf = Vec::with_capacity(1 + 8 + data.len());
    buf.push(msg_type);
    buf.extend_from_slice(&sequence.to_be_bytes());
    buf.extend_from_slice(data);
    buf
}

pub fn parse_metadata_packet(data: &[u8]) -> Result<(String, u64), String> {

    if data.len() < 11 {
        return Err("Metadata demasiado corta".to_string());
    }

    let name_len = u16::from_be_bytes([data[1], data[2]]) as usize;

    if data.len() < 3 + name_len + 8 {
        return Err("Metadata incompleta".to_string());
    }

    let filename = match String::from_utf8(data[3..3 + name_len].to_vec()) {
        Ok(name) => name,
        Err(_) => return Err("Nombre de archivo no válido UTF-8".to_string()),
    };

    let size_start = 3 + name_len;
    let size_bytes: [u8; 8] = data[size_start..size_start + 8]
        .try_into()
        .map_err(|_| "Error al leer tamaño".to_string())?;
    let size = u64::from_be_bytes(size_bytes);

    Ok((filename, size))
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