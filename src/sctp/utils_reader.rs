use std::collections::HashMap;
use std::sync::mpsc::{SyncSender, Sender};
use std::path::PathBuf;
use crate::sctp::streams::{OutgoingStream};
use crate::sctp::network_protocol::NetworkCommand;
use crate::sctp::errors::FileHandlerError;
use std::sync::mpsc;
use crate::config::utils::{load_string_or_default, load_u8_or_default};
use crate::sctp::dcep::dcep_channel_open;
use crate::sctp::reader_state::SendState;
use crate::sctp::file_transfer_message::{serialize_metadata};
use crate::sctp::reader_file::reader_file_thread;
use crate::sctp::file_transfer_message::{UiEvent};

fn init_outgoing_stream(
    stream_id: u16,
    path: PathBuf,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) -> Result<(), FileHandlerError<()>> {
    eprintln!("🟡 [INIT_STREAM] Inicializando stream {}, path={:?}", stream_id, path);
    
    let stream = OutgoingStream::new(stream_id, path);
    active_streams.insert(stream_id, stream);
    
    let result = (|| {
        let label = load_string_or_default(
            "sctp",
            "data_channel_label",
            "default",
        );
        eprintln!("🟡 [INIT_STREAM] Creando DCEP para stream {}", stream_id);
        let dcep = dcep_channel_open(&label, true, true);
        
        eprintln!("🟡 [INIT_STREAM] Enviando DCEP al network para stream {}", stream_id);
        network_tx.send(NetworkCommand::WriteStream {
            stream_id,
            data: dcep,
        })?;
        
        eprintln!("✅ [INIT_STREAM] DCEP enviado exitosamente para stream {}", stream_id);
        
        if let Some(stream) = active_streams.get_mut(&stream_id) {
            stream.change_state(SendState::WaitingDcepAck);
        }
        Ok(())
    })();
    
    if result.is_err() {
        eprintln!("🔴 [INIT_STREAM] ERROR en stream {}: {:?}", stream_id, result);
        active_streams.remove(&stream_id);
        let _ = network_tx.send(NetworkCommand::CloseStream {
            stream_id,
        });
    }
    
    result
}

pub fn send_file(
    path: PathBuf,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) -> Result<u16, FileHandlerError<()>> {
    eprintln!("🟡 [SEND_FILE] Pidiendo stream para {:?}", path);
    
    let (response_tx, response_rx) = mpsc::channel();
    network_tx.send(NetworkCommand::OpenStream { response_tx })?;
    
    eprintln!("🟡 [SEND_FILE] Esperando respuesta del network...");
    let stream_id = response_rx.recv()??;
    
    eprintln!("✅ [SEND_FILE] Network asignó stream_id={}", stream_id);
    
    init_outgoing_stream(
        stream_id,
        path,
        network_tx,
        active_streams,
    )?;
    
    Ok(stream_id)
}

pub fn cancel_transfer(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>
) {
    let stream = match active_streams.remove(&stream_id) {
        Some(s) => s,
        None => return,
    };
    
    let cancel_type = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);

    let _ = stream.stop_tx().send(1);
    
    let _ = network_tx.send(NetworkCommand::WriteStream {
            stream_id,
            data: vec![cancel_type]
        });

    let _ = network_tx.send(NetworkCommand::CloseStream {
        stream_id,
    });
    let _ = ui_tx.send(UiEvent::TransferCanceled {
        path: stream.path().clone(),
    });
}

pub fn handle_reject(
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    if let Some(stream) = active_streams.remove(&stream_id) {
        let _ = ui_tx.send(UiEvent::TransferRejected { 
            path: stream.path().clone() 
        });
    }
    let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
}

pub fn handle_chunks_ready(
    stream_id: u16,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    let ready = load_u8_or_default("sctp", "chunks_ready", 0x15);
    if let Some(stream) = active_streams.get(&stream_id) {
        let _ = stream.stop_tx().send(ready);
    }
}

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
        .send(NetworkCommand::WriteStream {
            stream_id,
            data,
        })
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
        reader_file_thread(
            network_tx,
            stop_rx,
            stream_id,
            path,
            ui_tx_clone,
        );
    });
}
