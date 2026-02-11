
use crate::sctp::network_protocol::
    {NetworkCommand, PendingWrite};
use std::{
    net::SocketAddr, sync::mpsc::{Receiver, Sender, SyncSender}, time::Instant,
    sync::Arc,
};
use crate::sctp::utils_command::
    {handle_open_stream, handle_write_stream_single, handle_close_stream,
    create_stream_finished_signal, write_pending_chunks};

use sctp_proto::{
    Endpoint, Association,
    Event, DatagramEvent,
    Payload,
    StreamEvent,
    Stream,
    ClientConfig,
    TransportConfig,
};
use std::collections::VecDeque;
use std::time::Duration;
use std::sync::mpsc::RecvTimeoutError;
use crate::config::utils::{load_int_or_default};
use std::net::IpAddr;
use crate::media_capture_n_encoding::utils::BorrowedBuffer;
type UdpChannels = (Receiver<BorrowedBuffer>, Sender<Vec<u8>>);
use crate::sctp::streams::NetworkAddrs;

/// Lee todos los datos disponibles de un stream SCTP y los envía al canal
pub fn drain_stream(stream: &mut Stream<'_>, evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16) {
    let mut accumulated = Vec::new();
    
    loop {
        match stream.read() {
            Ok(Some(chunks)) => {
                let len = chunks.len();
                let mut buffer = vec![0u8; len];
                let n = chunks.read(&mut buffer).unwrap_or(0);
                accumulated.extend_from_slice(&buffer[..n]);
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }
    
    if !accumulated.is_empty() {
        let _ = evt_tx.send((stream_id, accumulated));
    }
}

pub fn send_transmit_via_udp(
    association: &mut Option<Association>,
    udp_tx: &Sender<Vec<u8>>,
    max_transmits: usize,  // <- NUEVO parámetro
) {
    if let Some(assoc) = association.as_mut() {
        let mut count = 0;
        loop {
            if count >= max_transmits {
                break;
            }
            
            let now = Instant::now();
            match assoc.poll_transmit(now) {
                Some(transmit) => {
                    if let Payload::RawEncode(chunks) = transmit.payload {
                        let mut buffer = Vec::new();
                        for chunk in chunks {
                            buffer.extend_from_slice(&chunk);
                        }
                        let _ = udp_tx.send(buffer);
                        count += 1;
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
    pending_writes: &mut VecDeque<PendingWrite>,
    buffered_cmd: &mut Option<NetworkCommand>,
    max_data_commands: usize,
) {
    let Some(assoc) = association.as_mut() else {
        return;
    };

    let mut data_commands_processed = 0;

    // Procesar comando buffered primero
    if let Some(cmd) = buffered_cmd.take() {
        if let NetworkCommand::WriteStream { stream_id, data } = cmd {
            if data_commands_processed < max_data_commands {
                let _ = handle_write_stream_single(assoc, pending_writes, stream_id, data);
                data_commands_processed += 1;
            } else {
                *buffered_cmd = Some(NetworkCommand::WriteStream { stream_id, data });
                return;
            }
        }
    }

    // Procesar comandos del canal
    loop {
        match cmd_rx.try_recv() {
            Ok(cmd) => {
                match cmd {
                    NetworkCommand::OpenStream { response_tx } => {
                        handle_open_stream(assoc, next_stream_id, response_tx);
                    }
                    NetworkCommand::CloseStream { stream_id } => {
                        let _ = handle_close_stream(assoc, pending_writes, stream_id);
                    }
                    NetworkCommand::Shutdown => {
                        let _ = assoc.shutdown();
                    }
                    NetworkCommand::WriteStream { stream_id, data } => {
                        if data_commands_processed >= max_data_commands {
                            *buffered_cmd = Some(NetworkCommand::WriteStream { stream_id, data });
                            return;
                        }
                        
                        let _ = handle_write_stream_single(assoc, pending_writes, stream_id, data);
                        data_commands_processed += 1;
                    }
                }
            }
            Err(_) => break,
        }
    }
}

fn setup_client_connection(
    endpoint: &mut Endpoint,
    association: &mut Option<Association>,
    remote_addr: SocketAddr,
) {
    let transport = TransportConfig::default()
        .with_max_receive_buffer_size(2_000_000)
        .with_max_message_size(2_000_000)
        .with_max_num_outbound_streams(100)
        .with_max_num_inbound_streams(100);
    
    let mut client_cfg = ClientConfig::default();
    client_cfg.transport = Arc::new(transport);

    match endpoint.connect(client_cfg, remote_addr) {
        Ok((_handle, assoc)) => {
            *association = Some(assoc);
        }
        Err(_) => {}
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
            // Copy from borrowed buffer before it returns to pool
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
    pending_writes: &mut VecDeque<PendingWrite>,
    udp_tx: &Sender<Vec<u8>>,
) {
    process_timeouts(association, Instant::now());
    write_pending_chunks(association, pending_writes);
    send_transmit_via_udp(association, udp_tx, 5);  
}

pub fn network_loop(
    mut endpoint: Endpoint,
    mut association: Option<Association>,
    udp: UdpChannels,
    cmd_rx: Receiver<NetworkCommand>,
    evt_tx: SyncSender<(u16, Vec<u8>)>,
    initial_stream_id: u16,
    addrs: NetworkAddrs,
) {
    let mut buffered_cmd: Option<NetworkCommand> = None;
    let local_ip = addrs.local_ip;
    let remote_addr = addrs.remote_addr;
    let local_addr = addrs.local_addr;

    if local_addr < remote_addr {
        setup_client_connection(&mut endpoint, &mut association, remote_addr);
    }

    let (udp_rx, udp_tx) = udp;
    let mut next_stream_id: u16 = initial_stream_id;
    let mut pending_writes: VecDeque<PendingWrite> = VecDeque::new();
    let sleep_duration = Duration::from_millis(
        load_int_or_default("sctp", "network_loop_max_sleep", 5)
    );

    loop {
        process_commands(
            &cmd_rx, 
            &mut association, 
            &mut next_stream_id, 
            &mut pending_writes,
            &mut buffered_cmd,
            10,
        );
        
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
        process_association_tasks(&mut association, &mut pending_writes, &udp_tx);
    }
}