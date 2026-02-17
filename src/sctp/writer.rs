use crate::sctp::file_transfer_message::FileTransferMessage;
use std::sync::{mpsc::Sender, mpsc::SyncSender, mpsc::Receiver, mpsc};
use crate::sctp::network_protocol::NetworkCommand;
use crate::sctp::dcep::{
    is_dcep_ack_packet, analyze_dcep_open,
    is_dcep_open_packet,
};
use crate::sctp::dcep_struct::{DcepDecision, DcepPolicy};
use crate::sctp::utils_writer::{handle_chunk_packet, handle_metadata_packet};
use crate::sctp::writer_state::{FileWriter, WriterInternalCommand};
use crate::sctp::file_transfer_message::{UiEvent, FileMessageTypes};
use crate::config::utils::{load_u8_or_default, load_int_or_default};
use std::time::Duration;
use std::sync::mpsc::RecvTimeoutError;

fn handle_dcep_packet(
    data: &[u8],
    stream_id: u16,
    writer_to_reader_tx: &Sender<FileTransferMessage>,
    network_tx: &SyncSender<NetworkCommand>,
) -> bool {
    if is_dcep_open_packet(data) {
        eprintln!("📨 [WRITER] Recibido DCEP OPEN en stream {}", stream_id);
        
        let dcep_policy = DcepPolicy::load();
        let decision = analyze_dcep_open(data, &dcep_policy);

        match decision {
            DcepDecision::Accept(ack_bytes) => {
                eprintln!("✅ [WRITER] Aceptando DCEP, enviando ACK ({} bytes)", ack_bytes.len());
                let _ = writer_to_reader_tx.send(FileTransferMessage::DeepAck { stream_id });
                let _ = network_tx.send(NetworkCommand::WriteStream {
                    stream_id,
                    data: ack_bytes,
                });
            }
            DcepDecision::Reject => {
                eprintln!("❌ [WRITER] Rechazando DCEP");
                let _ = writer_to_reader_tx.send(FileTransferMessage::Reject { stream_id });
            }
        }
        return true;
    }

    if is_dcep_ack_packet(data) {
        eprintln!("📨 [WRITER] Recibido DCEP ACK en stream {}", stream_id);
        let _ = writer_to_reader_tx.send(FileTransferMessage::DeepAck { stream_id });
        return true;
    }

    false
}

/// Procesa paquetes de file transfer que no son DCEP
fn handle_file_transfer_packet(
    data: &[u8],
    stream_id: u16,
    writer_to_reader_tx: &Sender<FileTransferMessage>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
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
            handle_chunk_packet(data, stream_id, writer_to_reader_tx, file_writer, ui_tx)
        }
        t if t == msg_types.accept => {
            let _ = writer_to_reader_tx.send(FileTransferMessage::Accept { stream_id });
        }
        t if t == msg_types.reject => {
            let _ = writer_to_reader_tx.send(FileTransferMessage::Reject { stream_id });
        }
        t if t == msg_types.cancel => {
            if let Ok(Some(path)) = file_writer.cancel_transfer(stream_id) {
                let _ = ui_tx.send(UiEvent::TransferCanceled { path: path.clone() });
            }
            let _ = writer_to_reader_tx.send(FileTransferMessage::Cancel { stream_id });
        }
        t if t == msg_types.ready => {
            let _ = writer_to_reader_tx.send(FileTransferMessage::ChunksReady { stream_id });
        }
        _ => {}
    }
}

fn handle_packet(
    data: &[u8],
    stream_id: u16,
    writer_to_reader_tx: &Sender<FileTransferMessage>,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
) {
    if handle_dcep_packet(data, stream_id, writer_to_reader_tx, network_tx) {
        return;
    }
    handle_file_transfer_packet(data, stream_id, writer_to_reader_tx, file_writer, ui_tx, internal_cmd_tx);
}

fn handle_ui_command_writer(
    cmd: UiEvent,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
) {
    if let UiEvent::CancelFile { stream_id } = cmd {
        println!("ENTRA");
        let _ = file_writer.cancel_transfer(stream_id);
        
        let cancel_type = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);
        let _ = network_tx.send(NetworkCommand::WriteStream { 
            stream_id, 
            data: vec![cancel_type]
        });
        
        let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
    }
}

fn handle_internal_command(
    cmd: WriterInternalCommand,
    file_writer: &mut FileWriter,
    network_tx: &SyncSender<NetworkCommand>,
) {
    match cmd {
        WriterInternalCommand::AcceptTransfer { stream_id, path } => {
            let _ = file_writer.accept_transfer(stream_id, path);
            let accept = load_u8_or_default("sctp", "file_message_type_accept", 0x12);
            let _ = network_tx.send(NetworkCommand::WriteStream { 
                stream_id, 
                data: vec![accept]
            });
        }
        WriterInternalCommand::RejectTransfer { stream_id } => {
            let _ = file_writer.reject_transfer(stream_id);
            let reject = load_u8_or_default("sctp", "file_message_type_reject", 0x13);
            let _ = network_tx.send(NetworkCommand::WriteStream { 
                stream_id, 
                data: vec![reject]
            });
            let _ = network_tx.send(NetworkCommand::CloseStream { stream_id });
        }
    }
}

fn process_network_packets(
    network_rx: &Receiver<(u16, Vec<u8>)>,
    timeout: Duration,
    writer_to_reader_tx: &Sender<FileTransferMessage>,
    network_tx: &SyncSender<NetworkCommand>,
    file_writer: &mut FileWriter,
    ui_tx: &Sender<UiEvent>,
    internal_cmd_tx: &Sender<WriterInternalCommand>,
) -> Result<(), RecvTimeoutError> {
    match network_rx.recv_timeout(timeout) {
        Ok((stream_id, data)) => {
            handle_packet(
                &data,
                stream_id,
                writer_to_reader_tx,
                network_tx,
                file_writer,
                ui_tx,
                internal_cmd_tx,
            );
            while let Ok((stream_id, data)) = network_rx.try_recv() {
                handle_packet(
                    &data,
                    stream_id,
                    writer_to_reader_tx,
                    network_tx,
                    file_writer,
                    ui_tx,
                    internal_cmd_tx,
                );
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

pub fn writer_thread_main(
    network_rx: Receiver<(u16, Vec<u8>)>,
    writer_to_reader_tx: Sender<FileTransferMessage>,
    network_tx: SyncSender<NetworkCommand>,
    ui_tx: Sender<UiEvent>,
    ui_rx: Receiver<UiEvent>,
) {
    let mut file_writer = FileWriter::new();
    let (internal_cmd_tx, internal_cmd_rx) = mpsc::channel::<WriterInternalCommand>();
    let timeout_const = load_int_or_default("sctp", "timeout_thread", 10);
    let timeout = Duration::from_millis(timeout_const);
    loop {
        while let Ok(cmd) = internal_cmd_rx.try_recv() {
            handle_internal_command(cmd, &mut file_writer, &network_tx);
        }
        while let Ok(cmd) = ui_rx.try_recv() {
            handle_ui_command_writer(cmd, &network_tx, &mut file_writer);
        }
        match process_network_packets(
            &network_rx,
            timeout,
            &writer_to_reader_tx,
            &network_tx,
            &mut file_writer,
            &ui_tx,
            &internal_cmd_tx,
        ) {
            Ok(()) => continue,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}