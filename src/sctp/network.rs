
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
type UdpChannels = (Receiver<Vec<u8>>, Sender<Vec<u8>>);
use crate::sctp::streams::NetworkAddrs;

/// Lee todos los datos disponibles de un stream SCTP y los envía al canal
pub fn drain_stream(stream: &mut Stream<'_>, evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16) {
    let drain_start = Instant::now();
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
        println!("[drain_stream] Drenados {} bytes del stream {}", accumulated.len(), stream_id);
        
        let send_start = Instant::now();
        match evt_tx.try_send((stream_id, accumulated.clone())) {
            Ok(_) => {
                println!("[drain_stream] Enviado al canal en {:?}", send_start.elapsed());
            }
            Err(e) => {
                println!("[drain_stream] ❌ ERROR: try_send() falló: {:?}", e);
                println!("[drain_stream] Canal lleno? Datos perdidos!");
            }
        }
        
        println!("[drain_stream] Total: {:?}", drain_start.elapsed());
    }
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
                        let _ = udp_tx.send(buffer);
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
    let fn_start = Instant::now();
    println!("[process_single_udp_packet] Procesando {} bytes", bytes.len());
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
    println!("[process_single_udp_packet] Tardó {:?}", fn_start.elapsed());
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
                // NO dividir los datos aquí
                if let Err(e) = handle_write_stream_single(
                    assoc,
                    pending_writes,
                    stream_id,
                    data,  // ← Enviar el Vec<u8> completo
                ) {
                    eprintln!("WriteStream error: {:?}", e);
                }
            }

            NetworkCommand::CloseStream { stream_id } => {
                let _ = handle_close_stream(assoc, pending_writes, stream_id);
            }

            NetworkCommand::Shutdown => {
                let _ = assoc.shutdown();
            }
        }
    }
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
    let local_ip = addrs.local_ip;
    let remote_addr = addrs.remote_addr;
    let local_addr = addrs.local_addr;

    if local_addr < remote_addr {
        let transport = TransportConfig::default()
            .with_max_receive_buffer_size(2_000_000)
            .with_max_message_size(2_000_000)
            .with_max_num_outbound_streams(100)
            .with_max_num_inbound_streams(100);
        
        let mut client_cfg = ClientConfig::default();
        client_cfg.transport = Arc::new(transport);

        match endpoint.connect(client_cfg, addrs.remote_addr) {
            Ok((_handle, assoc)) => {
                association = Some(assoc);
            }
            Err(_) => {
            }
        }
    }
    let (udp_rx, udp_tx) = udp;
    let mut next_stream_id: u16 = initial_stream_id;
    let mut pending_writes: VecDeque<PendingWrite> = VecDeque::new();
    let _max_sleep = Duration::from_millis(
        load_int_or_default("sctp", "network_loop_max_sleep", 5)
    );
    loop {
        let loop_start = Instant::now();
        process_commands(&cmd_rx, &mut association, &mut next_stream_id, &mut pending_writes);
        let sleep_duration = Duration::from_millis(5);
        let recv_start = Instant::now();
        match udp_rx.recv_timeout(sleep_duration) {
            Ok(bytes) => {
                let recv_time = recv_start.elapsed();
                println!("[network_loop] Paquete recibido en {:?}", recv_time);
                let now = Instant::now();
                process_single_udp_packet(
                    &mut endpoint,
                    &mut association,
                    bytes,
                    now,
                    &local_ip,
                    &remote_addr,
                    &evt_tx,
                );
            }
            Err(RecvTimeoutError::Timeout) => {
                let timeout_time = recv_start.elapsed();
                if timeout_time > Duration::from_millis(10) {
                    println!("[network_loop] ⚠️  Timeout tardó {:?} (esperado ~5ms)", timeout_time);
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
        process_timeouts(&mut association, Instant::now());
        write_pending_chunks(&mut association, &mut pending_writes);
        send_transmit_via_udp(&mut association, &udp_tx);
        let loop_time = loop_start.elapsed();
        if loop_time > Duration::from_millis(50) {
            println!("[network_loop] ⚠️  Iteración lenta: {:?}", loop_time);
        }
    }
}

