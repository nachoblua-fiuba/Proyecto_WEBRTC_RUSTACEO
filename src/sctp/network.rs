
use crate::sctp::file_transfer_message::
    {NetworkCommand};
use std::{
    net::SocketAddr, sync::mpsc::{Receiver, Sender, SyncSender}, time::Instant,
    sync::Arc,
};
use crate::sctp::utils_network::
    {handle_open_stream, handle_write_stream_single, handle_close_stream,
    create_stream_finished_signal, drain_stream_bytes,
    send_stream_event};

use sctp_proto::{
    Endpoint, Association,
    Event, DatagramEvent,
    Payload,
    StreamEvent,
    Stream,
    ClientConfig,
    TransportConfig,
    ServerConfig,
    EndpointConfig,
};
use std::time::Duration;
use std::sync::mpsc::RecvTimeoutError;
use crate::config::utils::{load_int_or_default, load_u8_or_default, load_u32_or_default, load_u16_or_default};
use std::net::IpAddr;
use crate::media_capture_n_encoding::utils::BorrowedBuffer;
type UdpChannels = (Receiver<BorrowedBuffer>, Sender<Vec<u8>>);
use crate::sctp::streams::NetworkAddrs;


fn load_transport_config() -> TransportConfig {
    TransportConfig::default()
        .with_max_receive_buffer_size(
            load_u32_or_default("sctp", "max_receive_buffer_size", 2_000_000)
        )
        .with_max_message_size(
            load_u32_or_default("sctp", "max_message_size", 2_000_000)
        )
        .with_max_num_outbound_streams(
            load_u16_or_default("sctp", "max_num_outbound_streams", 100)
        )
        .with_max_num_inbound_streams(
            load_u16_or_default("sctp", "max_num_inbound_streams", 100)
        )
        .with_rto_initial_ms(
            load_int_or_default("sctp", "rto_initial_ms", 10)
        )
        .with_rto_min_ms(
            load_int_or_default("sctp", "rto_min_ms", 5)
        )
        .with_rto_max_ms(
            load_int_or_default("sctp", "rto_max_ms", 50)
        )
}

/// Lee todos los datos disponibles de un stream SCTP y los envía al canal
pub fn drain_stream(stream: &mut Stream<'_>, evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16) {
    
    let accumulated = drain_stream_bytes(stream);
    if accumulated.is_empty() {
        let _ = evt_tx.send((stream_id, create_stream_finished_signal()));
    }
    send_stream_event(evt_tx, stream_id, accumulated);
}

pub fn send_transmit_via_udp(
    association: &mut Option<Association>,
    udp_tx: &Sender<Vec<u8>>,
) {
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
    if let Some((_, event)) =
        endpoint.handle(now, *remote_addr, *local_ip, None, bytes.into())
    {
        match event {
            DatagramEvent::NewAssociation(new_assoc) => {
                if association.is_none() {
                    *association = Some(new_assoc);
                }
            }
            DatagramEvent::AssociationEvent(ev) => {
                if let Some(assoc) = association.as_mut() {
                    assoc.handle_event(ev);
                    while let Some(event) = assoc.poll() {
                        match event {
                            Event::Stream(StreamEvent::Opened) => {
                            }
                            Event::Stream(StreamEvent::Readable { id }) => {
                                if let Ok(mut stream) = assoc.stream(id) {
                                    drain_stream(&mut stream, evt_tx, id);
                                }
                            }
                            Event::Stream(StreamEvent::Finished { id }) => {
                                let _ = evt_tx.send((id, create_stream_finished_signal()));
                            }
                            Event::Stream(StreamEvent::BufferedAmountLow { id }) => {
                                // Enviar ACK cuando el buffer se vacía suficiente
                                let chunks_ready = vec![load_u8_or_default("sctp", "chunks_ready", 0x15)];
                                let _ = evt_tx.send((id, chunks_ready));
                            }
                            _ => {}
                        }
                    }       
                    while let Some(mut stream) = assoc.accept_stream() {
                        let stream_id = stream.stream_identifier();
                        drain_stream(&mut stream, evt_tx, stream_id);
                    }
                }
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

pub fn process_commands(
    cmd_rx: &Receiver<NetworkCommand>,
    association: &mut Option<Association>,
    next_stream_id: &mut u16,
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
                
                if let Err(e) = handle_write_stream_single(
                    assoc,
                    stream_id,
                    data,
                ) {
                    eprintln!("WriteStream error: {:?}", e);
                }
            }

            NetworkCommand::CloseStream { stream_id } => {
                let _ = handle_close_stream(assoc, stream_id);
            }

            NetworkCommand::Shutdown => {
                let _ = assoc.shutdown();
            }
        }
    }
}

fn setup_client_connection(
    endpoint: &mut Endpoint,
    association: &mut Option<Association>,
    remote_addr: SocketAddr,
) {
    let transport = load_transport_config();
    
    let client_cfg = ClientConfig {
        transport: Arc::new(transport),
    };

    if let Ok((_handle, assoc)) = endpoint.connect(client_cfg, remote_addr) {
        *association = Some(assoc);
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

fn process_association_tasks(
    association: &mut Option<Association>,
    udp_tx: &Sender<Vec<u8>>,
) {
    process_timeouts(association, Instant::now());
    send_transmit_via_udp(association, udp_tx);
}

pub fn network_loop(
    udp: UdpChannels,
    cmd_rx: Receiver<NetworkCommand>,
    evt_tx: SyncSender<(u16, Vec<u8>)>,
    initial_stream_id: u16,
    addrs: NetworkAddrs,
) {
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
        setup_client_connection(&mut endpoint, &mut association, remote_addr);
    }

    let (udp_rx, udp_tx) = udp;
    let mut next_stream_id: u16 = initial_stream_id;
    let sleep_duration = Duration::from_millis(
        load_int_or_default("sctp", "network_loop_max_sleep", 5)
    );

    loop {
        process_commands(&cmd_rx, &mut association, &mut next_stream_id);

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
            break;
        }
        
        process_association_tasks(&mut association, &udp_tx);
    }
}