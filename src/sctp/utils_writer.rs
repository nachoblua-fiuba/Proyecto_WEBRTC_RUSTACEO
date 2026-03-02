use crate::sctp::file_transfer_message::{NetworkCommand, UiEvent};
use crate::sctp::streams::OutgoingStream;
use crate::sctp::utils_reader::cancel_transfer;
use crate::sctp::writer_state::{FileWriter, WriterInternalCommand};
use std::collections::HashMap;
use std::sync::mpsc::SyncSender;
use std::sync::{mpsc, mpsc::Receiver, mpsc::Sender};
use std::thread;

fn parse_metadata_packet(data: &[u8]) -> Result<(String, u64), String> {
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

fn process_ui_response_for_stream(
    stream_id: u16,
    resp_rx: Receiver<UiEvent>,
    internal_cmd_tx: Sender<WriterInternalCommand>,
) {
    match resp_rx.recv() {
        Ok(response) => match response {
            UiEvent::TransferAccepted { path } => {
                let _ =
                    internal_cmd_tx.send(WriterInternalCommand::AcceptTransfer { stream_id, path });
            }
            UiEvent::TransferRejectedWriter => {
                let _ = internal_cmd_tx.send(WriterInternalCommand::RejectTransfer { stream_id });
            }
            _ => {}
        },
        Err(_) => {
            let _ = internal_cmd_tx.send(WriterInternalCommand::RejectTransfer { stream_id });
        }
    }
}

fn parse_chunk_packet(data: &[u8]) -> Option<(u64, Vec<u8>)> {
    if data.len() < 9 {
        return None;
    }

    let sequence = u64::from_be_bytes([
        data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8],
    ]);

    let payload = data[9..].to_vec();

    Some((sequence, payload))
}

fn handle_chunk_ok(
    stream_id: u16,
    is_complete: bool,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
) {
    let file_info = file_writer.get_incoming(stream_id).map(|incoming| {
        (
            incoming.path().to_path_buf(),
            incoming.total_size(),
            incoming.received_size(),
        )
    });
    if let Some((path, total_size, bytes_sent)) = file_info {
        let _ = ui_tx.send(UiEvent::TransferSending {
            path: path.clone(),
            stream_id,
            total_size,
            bytes_sent,
        });
        if is_complete {
            let _ = ui_tx.send(UiEvent::TransferCompleted { path, stream_id });
            file_writer.cleanup_completed(stream_id);
        }
    }
}

/// Decide si acepta o no recibir el archivo.
pub fn handle_metadata_packet(
    data: &[u8],
    stream_id: u16,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
) {
    if let Ok((filename, size)) = parse_metadata_packet(data) {
        let (resp_tx, resp_rx) = mpsc::channel::<UiEvent>();
        file_writer.receive_metadata(stream_id, filename.clone(), size);

        let _ = ui_tx.send(UiEvent::TransferReceived {
            file_name: filename.clone(),
            size: size as usize,
            stream_id,
            response_tx: resp_tx.clone(),
        });

        let internal_cmd_tx_clone = internal_cmd_tx.clone();
        thread::spawn(move || {
            process_ui_response_for_stream(stream_id, resp_rx, internal_cmd_tx_clone);
        });
    }
}

fn handle_chunk_err(
    stream_id: u16,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    if let Some(incoming) = file_writer.get_incoming(stream_id) {
        let _ = ui_tx.send(UiEvent::TransferFailed {
            path: incoming.path().to_path_buf(),
        });
    }

    cancel_transfer(stream_id, network_tx, active_streams, ui_tx);
}

/// Procesa un paquete de chunk de archivo entrante.
pub fn handle_chunk_packet(
    data: &[u8],
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    let (sequence, payload) = match parse_chunk_packet(data) {
        Some(v) => v,
        None => return,
    };

    match file_writer.handle_chunk(stream_id, sequence, payload) {
        Ok(is_complete) => {
            handle_chunk_ok(stream_id, is_complete, file_writer, ui_tx);
        }
        Err(_) => {
            handle_chunk_err(stream_id, file_writer, ui_tx, network_tx, active_streams);
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::config::utils::load_u8_or_default;
    use crate::sctp::utils_reader_file::build_chunk_bytes;

    // ---------------------------------------------------------------
    // parse_metadata_packet
    // ---------------------------------------------------------------

    fn make_metadata(filename: &str, size: u64) -> Vec<u8> {
        let msg_type = load_u8_or_default("sctp", "file_message_type_metadata", 0x10);
        let name_bytes = filename.as_bytes();
        let name_len = name_bytes.len() as u16;
        let mut buf = vec![msg_type];
        buf.extend_from_slice(&name_len.to_be_bytes());
        buf.extend_from_slice(name_bytes);
        buf.extend_from_slice(&size.to_be_bytes());
        buf
    }

    #[test]
    fn test_parse_metadata_valid() {
        let data = make_metadata("photo.jpg", 1024);
        let (filename, size) = parse_metadata_packet(&data).unwrap();
        assert_eq!(filename, "photo.jpg");
        assert_eq!(size, 1024);
    }

    #[test]
    fn test_parse_metadata_empty_filename() {
        let data = make_metadata("", 42);
        let (filename, size) = parse_metadata_packet(&data).unwrap();
        assert_eq!(filename, "");
        assert_eq!(size, 42);
    }

    #[test]
    fn test_parse_metadata_too_short() {
        let data = vec![0x10, 0x00]; // menos de 11 bytes
        assert!(parse_metadata_packet(&data).is_err());
    }

    #[test]
    fn test_parse_metadata_truncated_after_name_len() {
        // name_len dice 10 pero no hay suficientes bytes
        let msg_type = load_u8_or_default("sctp", "file_message_type_metadata", 0x10);
        let data = vec![msg_type, 0x00, 0x0A, b'h', b'i']; // name_len=10 pero solo 2 chars
        assert!(parse_metadata_packet(&data).is_err());
    }

    #[test]
    fn test_parse_metadata_invalid_utf8() {
        let msg_type = load_u8_or_default("sctp", "file_message_type_metadata", 0x10);
        let invalid_name = vec![0xFF, 0xFE]; // UTF-8 inválido
        let name_len = invalid_name.len() as u16;
        let mut buf = vec![msg_type];
        buf.extend_from_slice(&name_len.to_be_bytes());
        buf.extend_from_slice(&invalid_name);
        buf.extend_from_slice(&42u64.to_be_bytes());
        assert!(parse_metadata_packet(&buf).is_err());
    }

    #[test]
    fn test_parse_metadata_minimum_valid_size() {
        // nombre de 1 char, tamaño 0 — mínimo que debería funcionar
        let data = make_metadata("a", 0);
        let (filename, size) = parse_metadata_packet(&data).unwrap();
        assert_eq!(filename, "a");
        assert_eq!(size, 0);
    }

    #[test]
    fn test_parse_metadata_large_size() {
        let data = make_metadata("big.bin", u64::MAX);
        let (_, size) = parse_metadata_packet(&data).unwrap();
        assert_eq!(size, u64::MAX);
    }

    #[test]
    fn test_parse_chunk_packet_valid() {
        let pkt = build_chunk_bytes(7, b"world");
        let (seq, payload) = parse_chunk_packet(&pkt).unwrap();
        assert_eq!(seq, 7);
        assert_eq!(payload, b"world");
    }

    #[test]
    fn test_parse_chunk_packet_too_short() {
        let data = vec![0x11, 0x00, 0x00]; // menos de 9 bytes
        assert!(parse_chunk_packet(&data).is_none());
    }

    #[test]
    fn test_parse_chunk_packet_empty_payload() {
        let pkt = build_chunk_bytes(1, b"");
        let (seq, payload) = parse_chunk_packet(&pkt).unwrap();
        assert_eq!(seq, 1);
        assert!(payload.is_empty());
    }

    #[test]
    fn test_parse_chunk_roundtrip() {
        let original_seq = 999u64;
        let original_payload = b"roundtrip test";
        let pkt = build_chunk_bytes(original_seq, original_payload);
        let (seq, payload) = parse_chunk_packet(&pkt).unwrap();
        assert_eq!(seq, original_seq);
        assert_eq!(payload, original_payload);
    }
}
