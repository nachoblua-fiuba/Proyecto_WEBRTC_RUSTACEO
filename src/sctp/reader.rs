use std::collections::HashMap;
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use crate::config::utils::load_int_or_default;
use crate::sctp::streams::{OutgoingStream};
use crate::sctp::network_protocol::NetworkCommand;
use crate::sctp::FileTransferMessage;
use crate::sctp::utils_reader::{send_file, cancel_transfer, handle_accept,
handle_dcep_ack, handle_reject, handle_chunks_ready};
use crate::sctp::file_transfer_message::UiEvent;
use std::time::Duration;
use std::sync::mpsc::RecvTimeoutError;


fn handle_ui_command_reader(
    cmd: UiEvent,
    network_tx: &SyncSender<NetworkCommand>,
    ui_tx: &Sender<UiEvent>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    match cmd {
        UiEvent::SendFile { path } => {
            match send_file(path.clone(), network_tx, active_streams) {
                Ok(stream_id) => { 
                    let _ = ui_tx.send(UiEvent::TransferStarted {
                        path,
                        stream_id,
                    });
                }
                Err(_) => {
                    let _ = ui_tx.send(UiEvent::TransferFailed { path });
                }
            }
        }
        
        UiEvent::CancelFile { stream_id } => {
            cancel_transfer(stream_id, network_tx, active_streams, ui_tx);
        }
        _ => {}
    }
}

pub fn handle_writer_event(
    msg: FileTransferMessage,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) {
    match msg {
        FileTransferMessage::Accept { stream_id } => {
            eprintln!("📨 [READER] Recibido ACCEPT para stream {}", stream_id);
            handle_accept(stream_id, network_tx, active_streams, ui_tx);
        }

        FileTransferMessage::Reject { stream_id } => {
            eprintln!("📨 [READER] Recibido REJECT para stream {}", stream_id);
            handle_reject(stream_id, network_tx, active_streams, ui_tx);
        }

        FileTransferMessage::Cancel { stream_id } => {
            eprintln!("📨 [READER] Recibido CANCEL para stream {}", stream_id);
            cancel_transfer(stream_id, network_tx, active_streams, ui_tx);
        }

        FileTransferMessage::DeepAck { stream_id } => {
            eprintln!("📨 [READER] Recibido DCEP ACK para stream {}", stream_id);
            handle_dcep_ack(stream_id, network_tx, active_streams, ui_tx);
        }
        FileTransferMessage::ChunksReady { stream_id } => {
            handle_chunks_ready(stream_id, active_streams);
        }
        _ => {}
    }
}

pub fn reader_thread_main(
    network_tx: SyncSender<NetworkCommand>,
    writer_to_reader_rx: Receiver<FileTransferMessage>,
    ui_rx: Receiver<UiEvent>,              
    ui_tx: Sender<UiEvent>,
) {
    let mut active_streams: HashMap<u16, OutgoingStream> = HashMap::new();
    let timeout_const = load_int_or_default("sctp", "timeout_thread", 10);
    let timeout = Duration::from_millis(timeout_const);

    loop {
        while let Ok(cmd) = ui_rx.try_recv() {
            handle_ui_command_reader(cmd, &network_tx, &ui_tx, &mut active_streams);
        }
        match writer_to_reader_rx.recv_timeout(timeout) {
            Ok(msg) => {
                handle_writer_event(msg, &network_tx, &mut active_streams, &ui_tx);
                while let Ok(msg) = writer_to_reader_rx.try_recv() {
                    handle_writer_event(msg, &network_tx, &mut active_streams, &ui_tx);
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}