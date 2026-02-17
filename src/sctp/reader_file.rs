use std::sync::mpsc::{SyncSender, Receiver, Sender};
use std::path::PathBuf;
use crate::sctp::network_protocol::NetworkCommand;
use crate::config::utils::load_usize_or_default;
use std::{
    fs::File,
    io::{Read},
};
use crate::sctp::file_transfer_message::{build_chunk_bytes, UiEvent};
use std::path::Path;
use crate::config::utils::{load_int_or_default};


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
    network_tx: &SyncSender<NetworkCommand>,
    stop_rx: &Receiver<u8>,
    stream_id: u16,
    chunk_size: usize,
    path: &Path,
    total_size: u64,
    ui_tx: &Sender<UiEvent>,
) -> Result<(), ()> {
    let mut buffer = vec![0u8; chunk_size];
    let mut sequence: u64 = 0;
    let window_size = load_int_or_default("sctp", "max_chunks_in_flight", 5);
    let mut pending_chunks = 0u64;
    let mut bytes_sent: u64 = 0;
    let mut window_bytes: u64 = 0;
    loop {
        if sequence == window_size {
            match stop_rx.recv() {
                Ok(_) => {
                    sequence = 0;
                    bytes_sent += window_bytes;
                    window_bytes = 0;
                    pending_chunks = pending_chunks.saturating_sub(window_size);

                    let _ = ui_tx.send(UiEvent::TransferSending {
                        path: path.to_path_buf(),
                        stream_id,
                        total_size,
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
            network_tx,
            stream_id,
            sequence,
            &buffer[..read_bytes],
        )?;
        sequence += 1;
        pending_chunks += 1;
        window_bytes += read_bytes as u64;
    }
    if window_bytes > 0 {
        bytes_sent += window_bytes;
        let _ = ui_tx.send(UiEvent::TransferSending {
            path: path.to_path_buf(),
            stream_id,
            total_size,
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
                path: path.clone()
            });
            return;
        }
    };

    let transfer_result = process_file_transfer(
        file,
        &network_tx,
        &stop_rx,
        stream_id,
        chunk_size,
        &path,
        total_size,
        &ui_tx,
    );

    finalize_transfer(
        transfer_result,
        &network_tx,
        stream_id,
        &path,
        &ui_tx,
    );
}