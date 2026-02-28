use crate::media_capture_and_processing::utils::BorrowedBuffer;
use crate::sctp::errors::FileHandlerError;
use crate::sctp::file_handler::FileHandler;
use crate::sctp::file_transfer_message::{NetworkCommand, UiEvent};
use crate::sctp::file_transfers::file_transfers_thread_main;
use crate::sctp::network::network_loop;
use crate::sctp::streams::NetworkAddrs;
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

pub type UdpRx = mpsc::Receiver<Vec<u8>>;
pub type UdpTx = mpsc::Sender<Vec<u8>>;

#[derive(Clone)]
pub struct SctpManager {
    pub ui_tx: Sender<UiEvent>,
    pub even_ids: bool,
}

/// Maneja la lógica relacionada con la transferencia de archivos, incluyendo la configuración de la conexión SCTP y el procesamiento de eventos relacionados con las transferencias.
impl SctpManager {
    pub fn new(even_ids: bool) -> (Self, Receiver<UiEvent>) {
        let (ui_tx, ui_rx) = mpsc::channel::<UiEvent>();

        let manager = Self { ui_tx, even_ids };

        (manager, ui_rx)
    }
    /// Inicia la conexión SCTP para la transferencia de archivos
    pub fn start_sctp_connection(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<BorrowedBuffer>,
        udp_tx: Sender<Vec<u8>>,
        ui_rx_writer: Receiver<UiEvent>,
        ui_tx_writer_clone: Sender<UiEvent>,
    ) -> Result<(), FileHandlerError<NetworkCommand>> {
        let file_handler = start_connection(local_addr, remote_addr, udp_rx, udp_tx)?;

        let network_tx = file_handler.network_tx();
        let (_, network_rx) = file_handler.take_receivers();

        thread::spawn(move || {
            file_transfers_thread_main(network_rx, network_tx, ui_tx_writer_clone, ui_rx_writer);
        });

        Ok(())
    }

    /// Inicia la conexión SCTP para la transferencia de archivos
    pub fn start_sctp_with_ui_channels(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<BorrowedBuffer>,
        udp_tx: Sender<Vec<u8>>,
    ) -> Result<(SctpManager, Receiver<UiEvent>), FileHandlerError<NetworkCommand>> {
        let even_ids = local_addr > remote_addr;

        let file_handler = start_connection(local_addr, remote_addr, udp_rx, udp_tx)?;

        let network_tx = file_handler.network_tx();
        let (_, network_rx) = file_handler.take_receivers();

        let (ui_tx_to_writer, ui_rx_from_ui) = mpsc::channel::<UiEvent>();
        let (ui_tx_from_writer, ui_rx_to_ui) = mpsc::channel::<UiEvent>();

        thread::spawn(move || {
            use std::panic;
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                file_transfers_thread_main(
                    network_rx,
                    network_tx,
                    ui_tx_from_writer,
                    ui_rx_from_ui,
                );
            }));
        });

        let manager = SctpManager {
            ui_tx: ui_tx_to_writer,
            even_ids,
        };

        Ok((manager, ui_rx_to_ui))
    }
}

/// Inicia la conexión SCTP para la transferencia de archivos.
fn start_connection(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    udp_rx: Receiver<BorrowedBuffer>,
    udp_tx: Sender<Vec<u8>>,
) -> Result<FileHandler, FileHandlerError<NetworkCommand>> {
    let use_even_ids = local_addr < remote_addr;
    let initial_stream_id = if use_even_ids { 0 } else { 1 };

    let addrs = NetworkAddrs {
        local_addr,
        remote_addr,
        local_ip: Some(local_addr.ip()),
    };

    let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(8);
    let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(8);
    let (writer_to_reader_tx, writer_to_reader_rx) = mpsc::channel();

    thread::spawn(move || {
        network_loop((udp_rx, udp_tx), cmd_rx, evt_tx, initial_stream_id, addrs);
    });

    Ok(FileHandler::new(
        cmd_tx,
        evt_rx,
        writer_to_reader_tx,
        writer_to_reader_rx,
    ))
}
