use crate::config::utils::load_int_or_default;
use crate::config::utils::load_usize_or_default;
use crate::sctp::errors::FileTransferError;
use crate::sctp::file_transfer_message::{NetworkCommand, UiEvent};
use crate::sctp::utils_reader_file::{
    FileTransferContext, close_stream, notify_transfer_progress, open_file_for_reading,
    send_file_chunks,
};
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, SyncSender};

fn finalize_transfer(
    transfer_result: Result<(), FileTransferError>,
    network_tx: &SyncSender<NetworkCommand>,
    stream_id: u16,
    path: &Path,
    ui_tx: &Sender<UiEvent>,
) {
    match transfer_result {
        Ok(_) => {
            let _ = ui_tx.send(UiEvent::TransferCompleted {
                path: path.to_path_buf(),
                stream_id,
            });
        }
        Err(FileTransferError::StopChannelClosed) => {
            let _ = ui_tx.send(UiEvent::TransferCanceled { stream_id });
        }
        Err(_) => {
            let _ = ui_tx.send(UiEvent::TransferSendingFailed { stream_id });
        }
    }
    close_stream(network_tx, stream_id);
}

fn process_file_transfer(
    mut file: File,
    ctx: FileTransferContext,
) -> Result<(), FileTransferError> {
    let window_size = load_int_or_default("sctp", "max_in_flight_chunks", 5);

    let (mut bytes_sent, window_bytes) = send_file_chunks(&mut file, &ctx, window_size)?;

    if window_bytes > 0 {
        bytes_sent += window_bytes;
        notify_transfer_progress(&ctx, bytes_sent);
    }

    Ok(())
}

/// Hilo lector de archivos para transferencias salientes.
///
/// Abre el archivo en `path`, lo fragmenta en chunks y los envía a través
/// del stream SCTP identificado por `stream_id`. Al finalizar, notifica
/// el resultado a la UI y cierra el stream.
pub fn reader_file_thread(
    network_tx: SyncSender<NetworkCommand>,
    stop_rx: Receiver<u8>,
    stream_id: u16,
    path: PathBuf,
    ui_tx: Sender<UiEvent>,
) {
    let chunk_size = load_usize_or_default("sctp", "file_chunk_size", 16 * 1024);
    let total_size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    let file = match open_file_for_reading(&path) {
        Ok(f) => f,
        Err(_) => {
            close_stream(&network_tx, stream_id);

            let _ = ui_tx.send(UiEvent::TransferSendingFailed { stream_id });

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
    finalize_transfer(transfer_result, &network_tx, stream_id, &path, &ui_tx);
}
