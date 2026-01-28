use std::net::{UdpSocket, SocketAddr};
use std::sync::{Arc, mpsc::Sender, mpsc::Receiver};
use roomrtc::sctp::file_handler::FileHandler;
use roomrtc::sctp::network_protocol::{NetworkCommand};
use roomrtc::sctp::errors::FileHandlerError;
use std::sync::mpsc;
use std::thread;
use std::env;
use std::collections::HashMap;
use roomrtc::sctp::network::network_loop;
use roomrtc::sctp::file_transfer_message::FileTransferMessage;
use roomrtc::sctp::writer::writer_thread_main;

use sctp_proto::{
    Association, Endpoint, EndpointConfig, ServerConfig,
    TransportConfig,
};
use roomrtc::config::utils::load_usize_or_default;
use roomrtc::sctp::reader::reader_thread_main;
use roomrtc::sctp::file_transfer_message::UiEvent;
use roomrtc::media_capture_n_encoding::utils::{
    BorrowedBuffer, ConcurrentBufferPool, ReaderDemultiplexerThread,
    UdpSocketSender, MessageType, demultiplexing_function,
};

pub type UdpRx = mpsc::Receiver<BorrowedBuffer>;
pub type UdpTx = mpsc::Sender<Vec<u8>>;

pub type UdpLoopChannels = (UdpRx, UdpTx);
pub type UdpLoopResult = Result<UdpLoopChannels, FileHandlerError<NetworkCommand>>;
use roomrtc::sctp::streams::NetworkAddrs;

fn create_optimized_transport() -> TransportConfig {
        TransportConfig::default()
            .with_max_receive_buffer_size(2_000_000)
            .with_max_message_size(2_000_000)
            .with_max_num_outbound_streams(100)
            .with_max_num_inbound_streams(100)
}

fn create_endpoint_and_association() -> (Endpoint, Option<Association>) {
    // Crear ServerConfig con transport optimizado
    let mut server_cfg = ServerConfig::default();
    server_cfg.transport = Arc::new(create_optimized_transport());
    
    // Crear endpoint
    let endpoint_config = Arc::new(EndpointConfig::default());
    let endpoint = Endpoint::new(endpoint_config, Some(Arc::new(server_cfg)));
    
    let association: Option<Association> = None;

    (endpoint, association)
}

pub fn start_connection(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    udp_rx: Receiver<BorrowedBuffer>,
    udp_tx: Sender<Vec<u8>>,
) -> Result<FileHandler, FileHandlerError<NetworkCommand>> {

    let use_even_ids = local_addr < remote_addr;
    let initial_stream_id = if use_even_ids { 0 } else { 1 };

    let max_in_flight = load_usize_or_default(
        "sctp",
        "max_in_flight_chunks",
        8,
    );

    let max_writer_chunks = load_usize_or_default(
        "sctp",
        "max_chunks_writer",
        8,
    );

    let (endpoint, association) = create_endpoint_and_association();

    let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(max_in_flight);
    let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(max_writer_chunks);  
    let (writer_to_reader_tx, writer_to_reader_rx) = mpsc::channel::<FileTransferMessage>();
    let udp_channels = (udp_rx, udp_tx);
    let addrs = NetworkAddrs {
        local_ip: Some(local_addr.ip()),
        remote_addr: remote_addr,
        local_addr,
    };
    
    std::thread::spawn(move || {
        network_loop(
            endpoint,
            association,
            udp_channels,
            cmd_rx,
            evt_tx,
            initial_stream_id,
            addrs,
        );
    });

    Ok(FileHandler::new(cmd_tx, evt_rx, writer_to_reader_tx, writer_to_reader_rx))
}

/// Holds the demultiplexer and sender threads to keep them alive
pub struct UdpLoopHandles {
    #[allow(dead_code)]
    demux: ReaderDemultiplexerThread,
    #[allow(dead_code)]
    sender: UdpSocketSender,
}

pub fn start_udp_loop(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
) -> Result<(UdpLoopChannels, UdpLoopHandles), FileHandlerError<NetworkCommand>> {
    let socket = UdpSocket::bind(local_addr)?;
    socket.set_read_timeout(Some(std::time::Duration::from_millis(100)))?;

    // Create buffer pool for zero-copy receives
    let buffer_pool = ConcurrentBufferPool::new(64 * 1024, 32);

    // Create channel for SCTP packets
    let (sctp_tx, sctp_rx) = mpsc::channel::<BorrowedBuffer>();

    // Build demux routing map
    let mut map = HashMap::new();
    map.insert(MessageType::SCTP, sctp_tx);

    // Clone socket for reader thread
    let reader_socket = socket.try_clone()?;

    // Create demultiplexer thread (handles incoming packets)
    let demux = ReaderDemultiplexerThread::new(
        buffer_pool,
        map,
        demultiplexing_function,
        reader_socket,
    );

    // Clone socket for sender thread
    let sender_socket = socket.try_clone()?;

    // Create sender thread (handles outgoing packets)
    let udp_sender = UdpSocketSender::new(sender_socket, remote_addr);
    let udp_tx = udp_sender.request_sender();

    let handles = UdpLoopHandles {
        demux,
        sender: udp_sender,
    };

    Ok(((sctp_rx, udp_tx), handles))
}


pub fn parse_addrs_from_args(
) -> Result<(SocketAddr, SocketAddr), FileHandlerError<NetworkCommand>> {
    let mut args = env::args().skip(1);

    let local_addr: SocketAddr = args
        .next()
        .ok_or_else(|| {
            FileHandlerError::InitializationFailed(
                "missing local_addr argument".into(),
            )
        })?
        .parse()?;

    let remote_addr: SocketAddr = args
        .next()
        .ok_or_else(|| {
            FileHandlerError::InitializationFailed(
                "missing remote_addr argument".into(),
            )
        })?
        .parse()?;

    Ok((local_addr, remote_addr))
}

fn main() -> Result<(), FileHandlerError<NetworkCommand>> {
    let (local_addr, remote_addr) = parse_addrs_from_args()?;

    let ((udp_to_sctp_rx, sctp_to_udp_tx), _udp_handles) =
        start_udp_loop(local_addr, remote_addr)?;

    let file_handler = start_connection(
        local_addr,
        remote_addr,
        udp_to_sctp_rx,
        sctp_to_udp_tx,
    )?;

    let (ui_tx_reader, ui_rx_reader) = mpsc::channel::<UiEvent>();
    let ui_tx_clone_reader = ui_tx_reader.clone();

    let (ui_tx_writer, ui_rx_writer) = mpsc::channel::<UiEvent>();
    let ui_tx_clone_writer = ui_tx_writer.clone();

    let network_tx = file_handler.network_tx();
    let writer_to_reader_tx = file_handler.writer_to_reader_tx();
    let network_tx_writer = file_handler.network_tx();

    let (writer_to_reader_rx, network_rx) = file_handler.take_receivers();

    thread::spawn(move || {
        reader_thread_main(
            network_tx,
            writer_to_reader_rx,  
            ui_rx_reader,                
            ui_tx_clone_reader,          
        );
    });

    thread::spawn(move || {
        writer_thread_main(network_rx, writer_to_reader_tx, network_tx_writer, ui_tx_clone_writer, ui_rx_writer);
    });

    Ok(())
}