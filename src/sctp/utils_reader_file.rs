use crate::config::utils::load_u8_or_default;
use crate::sctp::errors::FileTransferError;
use crate::sctp::file_transfer_message::{NetworkCommand, UiEvent};
use std::path::Path;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::{fs::File, io::Read};

/// Contexto compartido para una transferencia de archivo saliente.
///
/// Agrupa las referencias a canales y metadatos necesarios durante
/// el envío de chunks, para evitar pasar múltiples parámetros sueltos.
pub struct FileTransferContext<'a> {
    pub network_tx: &'a SyncSender<NetworkCommand>,
    pub stop_rx: &'a Receiver<u8>,
    pub ui_tx: &'a Sender<UiEvent>,
    pub path: &'a Path,
    pub stream_id: u16,
    pub total_size: u64,
    pub chunk_size: usize,
}

/// Construye los bytes de un mensaje de chunk de archivo.
pub fn build_chunk_bytes(sequence: u64, data: &[u8]) -> Vec<u8> {
    let msg_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);

    let mut buf = Vec::with_capacity(1 + 8 + data.len());
    buf.push(msg_type);
    buf.extend_from_slice(&sequence.to_be_bytes());
    buf.extend_from_slice(data);
    buf
}

/// Abre un archivo en modo lectura.
pub fn open_file_for_reading(path: &PathBuf) -> Result<File, std::io::Error> {
    File::open(path)
}

/// Serializa y envía un chunk al stream SCTP a través del canal de red.
pub fn send_chunk_to_network(
    network_tx: &SyncSender<NetworkCommand>,
    stream_id: u16,
    sequence: u64,
    chunk_data: &[u8],
) -> Result<(), FileTransferError> {
    let chunk_bytes = build_chunk_bytes(sequence, chunk_data);

    network_tx
        .send(NetworkCommand::WriteStream {
            stream_id,
            data: chunk_bytes,
        })
        .map_err(|_| FileTransferError::ChannelSendError)?;

    Ok(())
}

/// Envía un comando de cierre de stream a la capa de red.
pub fn close_stream(network_tx: &SyncSender<NetworkCommand>, stream_id: u16) {
    let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
}

/// Bloquea hasta recibir una confirmación de transmisión desde el hilo de red.
pub fn wait_for_window_acknowledgment(
    ctx: &FileTransferContext,
    sequence: &mut u64,
    pending_chunks: &mut u64,
    bytes_sent: &mut u64,
    window_bytes: &mut u64,
    window_size: u64,
) -> Result<(), FileTransferError> {
    ctx.stop_rx
        .recv()
        .map_err(|_| FileTransferError::StopChannelClosed)?;

    *sequence = 0;
    *bytes_sent += *window_bytes;
    *window_bytes = 0;
    *pending_chunks = pending_chunks.saturating_sub(window_size);

    // Este error lo ignorabas antes, lo mantenemos así
    let _ = ctx.ui_tx.send(UiEvent::TransferSending {
        path: ctx.path.to_path_buf(),
        stream_id: ctx.stream_id,
        total_size: ctx.total_size,
        bytes_sent: *bytes_sent,
    });

    Ok(())
}

/// Lee el archivo y envía sus chunks al stream SCTP usando una ventana deslizante.
pub fn send_file_chunks(
    file: &mut File,
    ctx: &FileTransferContext,
    window_size: u64,
) -> Result<(u64, u64), FileTransferError> {
    let mut buffer = vec![0u8; ctx.chunk_size];
    let mut sequence: u64 = 0;
    let mut pending_chunks: u64 = 0;
    let mut bytes_sent: u64 = 0;
    let mut window_bytes: u64 = 0;
    loop {
        if sequence == window_size {
            wait_for_window_acknowledgment(
                ctx,
                &mut sequence,
                &mut pending_chunks,
                &mut bytes_sent,
                &mut window_bytes,
                window_size,
            )?;
            continue;
        }
        let read_bytes = file.read(&mut buffer).map_err(FileTransferError::IoError)?;
        if read_bytes == 0 {
            break;
        }
        send_chunk_to_network(
            ctx.network_tx,
            ctx.stream_id,
            sequence,
            &buffer[..read_bytes],
        )?;
        sequence += 1;
        pending_chunks += 1;
        window_bytes += read_bytes as u64;
    }
    Ok((bytes_sent, window_bytes))
}

/// Notifica a la UI el progreso actual de la transferencia.
pub fn notify_transfer_progress(ctx: &FileTransferContext, bytes_sent: u64) {
    let _ = ctx.ui_tx.send(UiEvent::TransferSending {
        path: ctx.path.to_path_buf(),
        stream_id: ctx.stream_id,
        total_size: ctx.total_size,
        bytes_sent,
    });
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn test_build_chunk_bytes_offsets() {
        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let payload = b"hello";
        let pkt = build_chunk_bytes(42, payload);

        assert_eq!(pkt[0], chunk_type, "type byte incorrecto");
        let seq = u64::from_be_bytes(pkt[1..9].try_into().unwrap());
        assert_eq!(seq, 42, "sequence incorrecto");
        assert_eq!(&pkt[9..], payload, "payload incorrecto");
    }

    #[test]
    fn test_build_chunk_bytes_empty_payload() {
        let pkt = build_chunk_bytes(0, b"");
        assert_eq!(pkt.len(), 9);
    }

    #[test]
    fn test_build_chunk_bytes_sequence_zero() {
        let pkt = build_chunk_bytes(0, b"x");
        let seq = u64::from_be_bytes(pkt[1..9].try_into().unwrap());
        assert_eq!(seq, 0);
    }

    #[test]
    fn test_build_chunk_bytes_sequence_max() {
        let pkt = build_chunk_bytes(u64::MAX, b"x");
        let seq = u64::from_be_bytes(pkt[1..9].try_into().unwrap());
        assert_eq!(seq, u64::MAX);
    }
}
