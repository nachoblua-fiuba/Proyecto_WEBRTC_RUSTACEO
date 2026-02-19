use std::sync::{mpsc::Sender, mpsc, mpsc::Receiver};
use crate::sctp::writer_state::{FileWriter, WriterInternalCommand};
use crate::sctp::file_transfer_message::{UiEvent, NetworkCommand};
use std::thread;
use std::collections::HashMap;
use crate::sctp::streams::{OutgoingStream};
use std::sync::{mpsc::SyncSender};
use crate::sctp::utils_reader::{cancel_transfer};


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

pub fn process_ui_response_for_stream(
    stream_id: u16,
    resp_rx: Receiver<UiEvent>,
    internal_cmd_tx: Sender<WriterInternalCommand>,
) {
    match resp_rx.recv() {
        Ok(response) => {
            match response {
                UiEvent::TransferAccepted { path } => {
                    let _ = internal_cmd_tx.send(
                        WriterInternalCommand::AcceptTransfer { stream_id, path }
                    );
                }
                UiEvent::TransferRejectedWriter => {
                    let _ = internal_cmd_tx.send(
                        WriterInternalCommand::RejectTransfer { stream_id }
                    );
                }
                _ => {}
            }
        }
        Err(_) => {
            let _ = internal_cmd_tx.send(
                WriterInternalCommand::RejectTransfer { stream_id }
            );
        }
    }
}

fn parse_chunk_packet(data: &[u8]) -> Option<(u64, Vec<u8>)> {
    if data.len() < 9 {
        return None;
    }

    let sequence = u64::from_be_bytes([
        data[1], data[2], data[3], data[4],
        data[5], data[6], data[7], data[8],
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
    // Primero extraemos toda la información que necesitamos
    let file_info = file_writer.get_incoming(stream_id).map(|incoming| {
        (
            incoming.path().to_path_buf(),
            incoming.total_size(),
            incoming.received_size(),
        )
    });

    if let Some((path, total_size, bytes_sent)) = file_info {
        // Enviamos el evento de progreso
        let _ = ui_tx.send(UiEvent::TransferSending {
            path: path.clone(),
            stream_id,
            total_size,
            bytes_sent,
        });

        // Si está completo, enviamos el evento de completitud y limpiamos
        if is_complete {
            let _ = ui_tx.send(UiEvent::TransferCompleted {
                path,
                stream_id,
            });
            // Ahora podemos limpiar el archivo del HashMap
            file_writer.cleanup_completed(stream_id);
        }
    }
}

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
            process_ui_response_for_stream(
                stream_id,
                resp_rx,
                internal_cmd_tx_clone,
            );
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