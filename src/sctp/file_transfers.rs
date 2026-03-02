use crate::config::utils::{load_int_or_default, load_u8_or_default};
use crate::logging::Logger;
use crate::sctp::dcep::{DcepDecision, DcepPolicy};
use crate::sctp::file_transfer_message::{FileMessageTypes, NetworkCommand, UiEvent};
use crate::sctp::streams::OutgoingStream;
use crate::sctp::utils_dcep::{analyze_dcep_open, is_dcep_ack_packet, is_dcep_open_packet};
use crate::sctp::utils_reader::{
    cancel_transfer, handle_accept, handle_chunks_ready, handle_dcep_ack, handle_reject, send_file,
};
use crate::sctp::utils_writer::{handle_chunk_packet, handle_metadata_packet};
use crate::sctp::writer_state::{FileWriter, WriterInternalCommand};
use std::collections::HashMap;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{mpsc, mpsc::Receiver, mpsc::Sender, mpsc::SyncSender};
use std::time::Duration;

fn handle_dcep_packet(
    data: &[u8],
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
) -> bool {
    if is_dcep_open_packet(data) {
        let dcep_policy = DcepPolicy::load();
        let decision = analyze_dcep_open(data, &dcep_policy);

        match decision {
            DcepDecision::Accept(ack_bytes) => {
                handle_dcep_ack(stream_id, network_tx, active_streams, ui_tx);
                let _ = network_tx.send(NetworkCommand::WriteStream {
                    stream_id,
                    data: ack_bytes,
                });
            }
            DcepDecision::Reject => {
                handle_reject(stream_id, network_tx, active_streams, ui_tx);
            }
        }
        return true;
    }

    if is_dcep_ack_packet(data) {
        handle_dcep_ack(stream_id, network_tx, active_streams, ui_tx);
        return true;
    }
    false
}

fn handle_file_transfer_packet(
    data: &[u8],
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    let msg_types = FileMessageTypes::load();
    if data.is_empty() {
        return;
    }
    match data[0] {
        t if t == msg_types.metadata => {
            handle_metadata_packet(data, stream_id, file_writer, ui_tx, internal_cmd_tx)
        }
        t if t == msg_types.chunk => {
            handle_chunk_packet(
                data,
                stream_id,
                network_tx,
                file_writer,
                ui_tx,
                active_streams,
            );
        }
        t if t == msg_types.accept => {
            handle_accept(stream_id, network_tx, active_streams, ui_tx);
        }
        t if t == msg_types.reject => {
            handle_reject(stream_id, network_tx, active_streams, ui_tx);
        }
        t if t == msg_types.cancel => {
            if let Ok(Some(path)) = file_writer.cancel_transfer(stream_id) {
                let _ = ui_tx.send(UiEvent::TransferCanceled { path: path.clone() });
            }
            cancel_transfer(stream_id, network_tx, active_streams, ui_tx);
        }
        t if t == msg_types.ready => {
            handle_chunks_ready(stream_id, active_streams);
        }
        _ => {}
    }
}

fn handle_packet(
    data: &[u8],
    stream_id: u16,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) {
    if handle_dcep_packet(data, stream_id, network_tx, active_streams, ui_tx) {
        return;
    }
    handle_file_transfer_packet(
        data,
        stream_id,
        network_tx,
        file_writer,
        ui_tx,
        internal_cmd_tx,
        active_streams,
    );
}

fn handle_ui_command_writer(
    cmd: UiEvent,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    active_streams: &mut HashMap<u16, OutgoingStream>,
    ui_tx: &Sender<UiEvent>,
    logger: &Logger,
) {
    match cmd {
        UiEvent::SendFile { path } => match send_file(path.clone(), network_tx, active_streams) {
            Ok(stream_id) => {
                let _ = ui_tx.send(UiEvent::TransferStarted { path, stream_id });
            }
            Err(_) => {
                logger.error(&format!("failed to send file: {}", path.display()));
                let _ = ui_tx.send(UiEvent::TransferFailed { path });
            }
        },
        UiEvent::CancelFile { stream_id } => {
            let _ = file_writer.cancel_transfer(stream_id);

            let cancel_type = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);
            let _ = network_tx.send(NetworkCommand::WriteStream {
                stream_id,
                data: vec![cancel_type],
            });

            let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
        }
        _ => {}
    }
}

fn handle_internal_command(
    cmd: WriterInternalCommand,
    file_writer: &mut FileWriter,
    network_tx: &SyncSender<NetworkCommand>,
    logger: &Logger,
) {
    match cmd {
        WriterInternalCommand::AcceptTransfer { stream_id, path } => {
            if let Err(e) = file_writer.accept_transfer(stream_id, path) {
                logger.error(&format!(
                    "failed to accept transfer on stream {}: {:?}",
                    stream_id, e
                ));
            }
            let accept = load_u8_or_default("sctp", "file_message_type_accept", 0x12);
            let _ = network_tx.send(NetworkCommand::WriteStream {
                stream_id,
                data: vec![accept],
            });
        }
        WriterInternalCommand::RejectTransfer { stream_id } => {
            let _ = file_writer.reject_transfer(stream_id);
            let reject = load_u8_or_default("sctp", "file_message_type_reject", 0x13);
            let _ = network_tx.send(NetworkCommand::WriteStream {
                stream_id,
                data: vec![reject],
            });
            let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
        }
    }
}

fn process_network_packets(
    network_rx: &Receiver<(u16, Vec<u8>)>,
    timeout: Duration,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
    active_streams: &mut HashMap<u16, OutgoingStream>,
) -> Result<(), RecvTimeoutError> {
    match network_rx.recv_timeout(timeout) {
        Ok((stream_id, data)) => {
            handle_packet(
                &data,
                stream_id,
                network_tx,
                file_writer,
                ui_tx,
                internal_cmd_tx,
                active_streams,
            );
            while let Ok((stream_id, data)) = network_rx.try_recv() {
                handle_packet(
                    &data,
                    stream_id,
                    network_tx,
                    file_writer,
                    ui_tx,
                    internal_cmd_tx,
                    active_streams,
                );
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Hilo principal de transferencia de archivos.
/// Gestiona el ciclo de vida completo de las transferencias entrantes y salientes.
pub fn file_transfers_thread_main(
    network_rx: Receiver<(u16, Vec<u8>)>,
    network_tx: SyncSender<NetworkCommand>,
    ui_tx: Sender<UiEvent>,
    ui_rx: Receiver<UiEvent>,
) {
    let logger = Logger::new("file_transfers", "file_transfers.log");
    logger.info("file transfers thread started");
    let mut file_writer = FileWriter::new();
    let mut active_streams: HashMap<u16, OutgoingStream> = HashMap::new();
    let (internal_cmd_tx, internal_cmd_rx) = mpsc::channel::<WriterInternalCommand>();
    let timeout_const = load_int_or_default("sctp", "timeout_thread", 10);
    let timeout = Duration::from_millis(timeout_const);
    loop {
        while let Ok(cmd) = internal_cmd_rx.try_recv() {
            handle_internal_command(cmd, &mut file_writer, &network_tx, &logger);
        }
        while let Ok(cmd) = ui_rx.try_recv() {
            handle_ui_command_writer(
                cmd,
                &network_tx,
                &mut file_writer,
                &mut active_streams,
                &ui_tx,
                &logger,
            );
        }
        match process_network_packets(
            &network_rx,
            timeout,
            &network_tx,
            &mut file_writer,
            &ui_tx,
            &internal_cmd_tx,
            &mut active_streams,
        ) {
            Ok(()) => continue,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => {
                logger.info("network channel disconnected, shutting down");
                break;
            }
        }
    }
}
