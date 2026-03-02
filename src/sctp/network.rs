use crate::sctp::file_transfer_message::NetworkCommand;
use crate::sctp::utils_network::{
    handle_association_event, handle_close_stream, handle_open_stream, handle_write_stream_single,
    load_transport_config,
};
use std::{
    net::SocketAddr,
    sync::Arc,
    sync::mpsc::{Receiver, Sender, SyncSender},
    time::Instant,
};

use crate::config::utils::load_int_or_default;
use crate::media_capture_and_processing::utils::BorrowedBuffer;
use sctp_proto::{
    Association, ClientConfig, DatagramEvent, Endpoint, EndpointConfig, Payload, ServerConfig,
};
use std::net::IpAddr;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;
type UdpChannels = (Receiver<BorrowedBuffer>, Sender<Vec<u8>>);
use crate::logging::Logger;
use crate::sctp::streams::NetworkAddrs;

fn send_transmit_via_udp(association: &mut Option<Association>, udp_tx: &Sender<Vec<u8>>) {
    if let Some(assoc) = association.as_mut() {
        loop {
            let now = Instant::now();
            match assoc.poll_transmit(now) {
                Some(transmit) => {
                    if let Payload::RawEncode(chunks) = transmit.payload {
                        let mut buffer = Vec::new();
                        for chunk in chunks {
                            buffer.extend_from_slice(&chunk);
                        }
                        if udp_tx.send(buffer).is_err() {
                            break;
                        }
                    }
                }
                None => break,
            }
        }
    }
}

fn process_single_udp_packet(
    endpoint: &mut Endpoint,
    association: &mut Option<Association>,
    bytes: Vec<u8>,
    now: Instant,
    local_ip: &Option<IpAddr>,
    remote_addr: &SocketAddr,
    evt_tx: &SyncSender<(u16, Vec<u8>)>,
) {
    if let Some((_, event)) = endpoint.handle(now, *remote_addr, *local_ip, None, bytes.into()) {
        match event {
            DatagramEvent::NewAssociation(new_assoc) => {
                if association.is_none() {
                    *association = Some(new_assoc);
                }
            }
            DatagramEvent::AssociationEvent(ev) => {
                handle_association_event(association, ev, evt_tx);
            }
        }
    }
}

fn process_timeouts(association: &mut Option<Association>, now: Instant) {
    if let Some(assoc) = association.as_mut() {
        while let Some(next_timeout) = assoc.poll_timeout() {
            if next_timeout <= now {
                assoc.handle_timeout(now);
            } else {
                break;
            }
        }
    }
}

fn process_commands(
    cmd_rx: &Receiver<NetworkCommand>,
    association: &mut Option<Association>,
    next_stream_id: &mut u16,
    logger: &Logger,
) {
    let Some(assoc) = association.as_mut() else {
        return;
    };
    while let Ok(cmd) = cmd_rx.try_recv() {
        match cmd {
            NetworkCommand::OpenStream { response_tx } => {
                handle_open_stream(assoc, next_stream_id, response_tx);
            }
            NetworkCommand::WriteStream { stream_id, data } => {
                if let Err(e) = handle_write_stream_single(assoc, stream_id, data) {
                    logger.error(&format!(
                        "WriteStream error on stream {}: {:?}",
                        stream_id, e
                    ));
                }
            }
            NetworkCommand::CloseStream { stream_id } => {
                let _ = handle_close_stream(assoc, stream_id);
            }
            NetworkCommand::Shutdown => {
                logger.info("shutdown command received");
                let _ = assoc.shutdown();
            }
        }
    }
}

fn setup_client_connection(
    endpoint: &mut Endpoint,
    association: &mut Option<Association>,
    remote_addr: SocketAddr,
    logger: &Logger,
) {
    let transport = load_transport_config();

    let client_cfg = ClientConfig {
        transport: Arc::new(transport),
    };

    match endpoint.connect(client_cfg, remote_addr) {
        Ok((_handle, assoc)) => {
            logger.info(&format!("connected to {}", remote_addr));
            *association = Some(assoc);
        }
        Err(e) => {
            logger.error(&format!("failed to connect to {}: {:?}", remote_addr, e));
        }
    }
}

fn handle_udp_receive(
    udp_rx: &Receiver<BorrowedBuffer>,
    sleep_duration: Duration,
    endpoint: &mut Endpoint,
    association: &mut Option<Association>,
    local_ip: &Option<IpAddr>,
    remote_addr: &SocketAddr,
    evt_tx: &SyncSender<(u16, Vec<u8>)>,
) -> bool {
    match udp_rx.recv_timeout(sleep_duration) {
        Ok(borrowed) => {
            let now = Instant::now();
            let bytes = borrowed.get_data().to_vec();
            drop(borrowed);
            process_single_udp_packet(
                endpoint,
                association,
                bytes,
                now,
                local_ip,
                remote_addr,
                evt_tx,
            );
            true
        }
        Err(RecvTimeoutError::Timeout) => true,
        Err(RecvTimeoutError::Disconnected) => false,
    }
}

fn process_association_tasks(association: &mut Option<Association>, udp_tx: &Sender<Vec<u8>>) {
    process_timeouts(association, Instant::now());
    send_transmit_via_udp(association, udp_tx);
}

/// Hilo principal de red SCTP sobre UDP.
///
/// Gestiona el endpoint SCTP, la asociación con el peer y el flujo
/// bidireccional de datos.
pub fn network_loop(
    udp: UdpChannels,
    cmd_rx: Receiver<NetworkCommand>,
    evt_tx: SyncSender<(u16, Vec<u8>)>,
    initial_stream_id: u16,
    addrs: NetworkAddrs,
) {
    let logger = Logger::new("network_loop", "network.log");
    logger.info("network loop started");
    let transport = load_transport_config();
    let mut server_cfg = ServerConfig::default();
    server_cfg.transport = Arc::new(transport);
    let endpoint_config = Arc::new(EndpointConfig::default());
    let mut endpoint = Endpoint::new(endpoint_config, Some(Arc::new(server_cfg)));
    let mut association = None;
    let local_ip = addrs.local_ip;
    let remote_addr = addrs.remote_addr;
    let local_addr = addrs.local_addr;
    if local_addr > remote_addr {
        logger.info("acting as client, connecting to remote");
        setup_client_connection(&mut endpoint, &mut association, remote_addr, &logger);
    }
    let (udp_rx, udp_tx) = udp;
    let mut next_stream_id: u16 = initial_stream_id;
    let sleep_duration =
        Duration::from_millis(load_int_or_default("sctp", "network_loop_max_sleep", 5));
    loop {
        process_commands(&cmd_rx, &mut association, &mut next_stream_id, &logger);
        let should_continue = handle_udp_receive(
            &udp_rx,
            sleep_duration,
            &mut endpoint,
            &mut association,
            &local_ip,
            &remote_addr,
            &evt_tx,
        );
        if !should_continue {
            logger.info("acting as client, connecting to remote");
            break;
        }
        process_association_tasks(&mut association, &udp_tx);
    }
}
