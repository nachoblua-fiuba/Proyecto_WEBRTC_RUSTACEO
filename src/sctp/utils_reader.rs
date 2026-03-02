use crate::config::utils::{load_string_or_default, load_u8_or_default};
use crate::sctp::errors::FileHandlerError;
use crate::sctp::file_transfer_message::UiEvent;
use crate::sctp::file_transfer_message::{NetworkCommand, SendState};
use crate::sctp::reader_file::reader_file_thread;
use crate::sctp::streams::OutgoingStream;
use crate::sctp::utils_dcep::dcep_channel_open;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::mpsc::{Sender, SyncSender};

fn serialize_metadata(filename: &str, size: u64) -> Vec<u8> {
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

fn init_outgoing_stream(
    stream_id: u16,
    path: PathBuf,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) -> Result<(), FileHandlerError<()>> {
    let stream = OutgoingStream::new(stream_id, path);
    active_streams.insert(stream_id, stream);
    let result = (|| {
        let label = load_string_or_default("sctp", "data_channel_label", "default");
        let dcep = dcep_channel_open(&label, true, true);
        network_tx.send(NetworkCommand::WriteStream {
            stream_id,
            data: dcep,
        })?;
        if let Some(stream) = active_streams.get_mut(&stream_id) {
            stream.change_state(SendState::WaitingDcepAck);
        }
        Ok(())
    })();
    if result.is_err() {
        active_streams.remove(&stream_id);
        let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
    }
    result
}

/// Solicita abrir un stream SCTP e inicia el proceso de transferencia saliente.
pub fn send_file(
    path: PathBuf,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) -> Result<u16, FileHandlerError<()>> {
    let (response_tx, response_rx) = mpsc::channel();
    network_tx.send(NetworkCommand::OpenStream { response_tx })?;

    let stream_id = response_rx.recv()??;

    init_outgoing_stream(stream_id, path, network_tx, active_streams)?;

    Ok(stream_id)
}

/// Cancela una transferencia saliente en curso.
pub fn cancel_transfer(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    let stream = match active_streams.remove(&stream_id) {
        Some(s) => s,
        None => return,
    };
    let cancel_type = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);

    let _ = stream.stop_tx().send(1);

    let _ = network_tx.send(NetworkCommand::WriteStream {
        stream_id,
        data: vec![cancel_type],
    });

    let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
    let _ = ui_tx.send(UiEvent::TransferCanceled {
        path: stream.path().clone(),
    });
}

/// Maneja el rechazo de una transferencia por parte del peer.
pub fn handle_reject(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    if let Some(stream) = active_streams.remove(&stream_id) {
        let _ = ui_tx.send(UiEvent::TransferRejected {
            path: stream.path().clone(),
        });
    }
    let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
}

/// Notifica al hilo lector que el receptor está listo para recibir más chunks.
pub fn handle_chunks_ready(stream_id: u16, active_streams: &mut HashMap<u16, OutgoingStream>) {
    let ready = load_u8_or_default("sctp", "chunks_ready", 0x15);
    if let Some(stream) = active_streams.get(&stream_id) {
        let _ = stream.stop_tx().send(ready);
    }
}

/// Maneja la recepción de un DCEP ACK para un stream saliente.
pub fn handle_dcep_ack(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    let stream = match active_streams.get_mut(&stream_id) {
        Some(s) => s,
        None => return,
    };
    let filename = match stream.path().file_name() {
        Some(name) => name.to_string_lossy().to_string(),
        None => return,
    };
    let size = match std::fs::metadata(stream.path()) {
        Ok(meta) => meta.len(),
        Err(_) => {
            let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
            active_streams.remove(&stream_id);
            return;
        }
    };
    let data = serialize_metadata(&filename, size);
    if network_tx
        .send(NetworkCommand::WriteStream { stream_id, data })
        .is_err()
    {
        let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
        active_streams.remove(&stream_id);
        return;
    }
    stream.change_state(SendState::WaitingAccept);
    let _ = ui_tx.send(UiEvent::TransferWaitingAccept {
        path: stream.path().clone(),
    });
}

/// Maneja la aceptación de una transferencia por parte del peer.
pub fn handle_accept(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    let stream = match active_streams.get_mut(&stream_id) {
        Some(s) => s,
        None => return,
    };
    stream.change_state(SendState::Sending);
    let stop_rx = match stream.take_stop_rx() {
        Some(rx) => rx,
        None => return,
    };
    let path = stream.path().clone();
    let network_tx = network_tx.clone();
    let ui_tx_clone = ui_tx.clone();
    std::thread::spawn(move || {
        reader_file_thread(network_tx, stop_rx, stream_id, path, ui_tx_clone);
    });
}
