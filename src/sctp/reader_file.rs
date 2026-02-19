use std::sync::mpsc::{SyncSender, Receiver, Sender};
use std::path::PathBuf;
use crate::config::utils::load_usize_or_default;
use std::{
    fs::File,
    io::{Read},
};
use crate::sctp::file_transfer_message::{UiEvent, NetworkCommand};
use std::path::Path;
use crate::config::utils::{load_int_or_default, load_u8_or_default};

pub struct FileTransferContext<'a> {
    pub network_tx: &'a SyncSender<NetworkCommand>,
    pub stop_rx: &'a Receiver<u8>,
    pub ui_tx: &'a Sender<UiEvent>,
    pub path: &'a Path,
    pub stream_id: u16,
    pub total_size: u64,
    pub chunk_size: usize,
}

fn build_chunk_bytes(sequence: u64, data: &[u8]) -> Vec<u8> {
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

fn open_file_for_reading(path: &PathBuf) -> Result<File, std::io::Error> {
    File::open(path)
}

fn send_chunk_to_network(
    network_tx: &SyncSender<NetworkCommand>,
    stream_id: u16,
    sequence: u64,
    chunk_data: &[u8],
) -> Result<(), ()> {
    let chunk_bytes = build_chunk_bytes(sequence, chunk_data);
    
    network_tx
        .send(NetworkCommand::WriteStream {
            stream_id,
            data: chunk_bytes,
        })
        .map_err(|_| ())
}

fn close_stream(
    network_tx: &SyncSender<NetworkCommand>,
    stream_id: u16,
) {
    let _ = network_tx.send(NetworkCommand::CloseStream {
        stream_id,
    });
}

fn finalize_transfer(
    transfer_result: Result<(), ()>,
    network_tx: &SyncSender<NetworkCommand>,
    stream_id: u16,
    path: &Path,
    ui_tx: &Sender<UiEvent>,
) {
    match transfer_result {
        Ok(_) => {
            close_stream(network_tx, stream_id);
            let _ = ui_tx.send(UiEvent::TransferCompleted { 
                path: path.to_path_buf(),
                stream_id,
            });
        }
        Err(_) => {
            let _ = ui_tx.send(UiEvent::TransferFailed { 
                path: path.to_path_buf()
            });
            close_stream(network_tx, stream_id);
        }
    }
}

fn process_file_transfer(
    mut file: File,
    ctx: FileTransferContext,
) -> Result<(), ()> {
    let mut buffer = vec![0u8; ctx.chunk_size];
    let mut sequence: u64 = 0;

    let window_size = load_int_or_default("sctp", "max_in_flight_chunks", 5);

    let mut pending_chunks = 0u64;
    let mut bytes_sent: u64 = 0;
    let mut window_bytes: u64 = 0;

    loop {
        if sequence == window_size {
            match ctx.stop_rx.recv() {
                Ok(_) => {
                    sequence = 0;
                    bytes_sent += window_bytes;
                    window_bytes = 0;
                    pending_chunks = pending_chunks.saturating_sub(window_size);

                    let _ = ctx.ui_tx.send(UiEvent::TransferSending {
                        path: ctx.path.to_path_buf(),
                        stream_id: ctx.stream_id,
                        total_size: ctx.total_size,
                        bytes_sent,
                    });

                    continue;
                }
                Err(_) => return Err(()),
            }
        }

        let read_bytes = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => return Err(()),
        };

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

    if window_bytes > 0 {
        bytes_sent += window_bytes;

        let _ = ctx.ui_tx.send(UiEvent::TransferSending {
            path: ctx.path.to_path_buf(),
            stream_id: ctx.stream_id,
            total_size: ctx.total_size,
            bytes_sent,
        });
    }

    Ok(())
}

pub fn reader_file_thread(
    network_tx: SyncSender<NetworkCommand>,
    stop_rx: Receiver<u8>,
    stream_id: u16,
    path: PathBuf,
    ui_tx: Sender<UiEvent>,
) {
    let chunk_size = load_usize_or_default(
        "sctp",
        "file_chunk_size",
        16 * 1024,
    );

    let total_size = std::fs::metadata(&path)
        .map(|m| m.len())
        .unwrap_or(0);

    let file = match open_file_for_reading(&path) {
        Ok(f) => f,
        Err(_) => {
            close_stream(&network_tx, stream_id);

            let _ = ui_tx.send(UiEvent::TransferFailed {
                path: path.clone(),
            });

            return;
        }
    };

    let ctx = FileTransferContext {
        network_tx: &network_tx,
        stop_rx: &stop_rx,
        ui_tx: &ui_tx,
        path: &path,
        stream_id,
        total_size,
        chunk_size,
    };

    let transfer_result = process_file_transfer(file, ctx);

    finalize_transfer(
        transfer_result,
        &network_tx,
        stream_id,
        &path,
        &ui_tx,
    );
}