
use crate::sctp::network_protocol::
    {NetworkCommand, PendingWrite};
use std::{
    sync::mpsc::{Receiver, Sender, SyncSender},
    time::{Instant},
};
use crate::sctp::utils_command::
    {handle_open_stream, handle_write_stream,
    write_pending_bytes, handle_close_stream,
    create_stream_finished_signal};

use sctp_proto::{
    Endpoint, Association,
    Event, DatagramEvent,
    Payload,
    StreamEvent,
    Stream,
};
use std::collections::VecDeque;
use std::time::Duration;
use std::sync::mpsc::RecvTimeoutError;
use crate::config::utils::{load_int_or_default, load_usize_or_default};

/// Lee todos los datos disponibles de un stream SCTP y los envía al canal
pub fn drain_stream(stream: &mut Stream<'_>, evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16) {
    let temp_buf_size = load_usize_or_default(
        "sctp",
        "stream_read_buffer_size",
        16 * 1024,
    );
    loop {
        match stream.read() {
            Ok(Some(chunks)) => {
                let mut buffer = Vec::new();
                let mut temp_buf = vec![0u8; temp_buf_size];

                loop {
                    match chunks.read(&mut temp_buf[..]) {
                        Ok(0) => break,
                        Ok(n) => buffer.extend_from_slice(&temp_buf[..n]),
                        Err(_) => break,
                    }
                }

                if !buffer.is_empty() {
                    let _ = evt_tx.send((stream_id, buffer));
                }
            }
            Ok(None) => break,
            Err(_) => break, 
        }
    }
}


pub fn process_events(
    association: &mut Association,
    evt_tx: &SyncSender<(u16, Vec<u8>)>,
) {
    while let Some(event) = association.poll() {
        match event {
            Event::Stream(StreamEvent::Readable { id }) => {
                if let Ok(mut stream) = association.stream(id) {
                    drain_stream(&mut stream, evt_tx, id);
                }
            }
            Event::Stream(StreamEvent::Finished { id }) => {
                let _ = evt_tx.send((id, create_stream_finished_signal()));
            }
            _ => {}
        }
    }
}

pub fn send_transmit_via_udp(
    association: &mut Association,
    udp_tx: &Sender<Vec<u8>>,
    now: Instant,
) {
    while let Some(transmit) = association.poll_transmit(now) {
        match transmit.payload {
            Payload::RawEncode(chunks) => {
                let mut buffer = Vec::new();
                for chunk in chunks {
                    buffer.extend_from_slice(&chunk);
                }
                let _ = udp_tx.send(buffer);
            }
            Payload::PartialDecode(_) => {
            }
        }
    }
}

fn process_single_udp_packet(
    endpoint: &mut Endpoint,
    association: &mut Association,
    bytes: Vec<u8>,
    now: Instant,
) {
    if let Some((_handle, DatagramEvent::AssociationEvent(assoc_event))) =
        endpoint.handle(
            now,
            association.remote_addr(),
            None,
            None,
            bytes.into(),
        )
    {
        association.handle_event(assoc_event);
    }
}

pub fn process_timeouts(
    association: &mut Association,
    now: Instant,
) {
    while let Some(next_timeout) = association.poll_timeout() {
        if next_timeout <= now {
            association.handle_timeout(now);
        } else {
            break;
        }
    }
}

pub fn process_commands(
    cmd_rx: &Receiver<NetworkCommand>,
    association: &mut Association,
    next_stream_id: &mut u16,
    pending_writes: &mut VecDeque<PendingWrite>,
) {
    while let Ok(cmd) = cmd_rx.try_recv() {
        match cmd {
            NetworkCommand::OpenStream { response_tx } => {
                handle_open_stream(association, next_stream_id, response_tx);
            }
            NetworkCommand::WriteStream { stream_id, data } => {
                let _result = handle_write_stream(
                    association,
                    pending_writes,
                    stream_id,
                    data,
                );
            }
            NetworkCommand::CloseStream { stream_id } => {
                let _result = handle_close_stream(
                    association,
                    pending_writes,
                    stream_id,
                );
            }
            NetworkCommand::Shutdown => {
                let _ = association.shutdown();
            }
        }
    }
}

pub fn network_loop(
    mut endpoint: Endpoint,
    mut association: Association,
    udp_rx: Receiver<Vec<u8>>,
    udp_tx: Sender<Vec<u8>>,
    cmd_rx: Receiver<NetworkCommand>,
    evt_tx: SyncSender<(u16, Vec<u8>)>,
    initial_stream_id: u16,
) {
     let mut next_stream_id: u16 = initial_stream_id;
    let mut pending_writes: VecDeque<PendingWrite> = VecDeque::new();
    let max_sleep = Duration::from_millis(
        load_int_or_default("sctp", "network_loop_max_sleep", 50)
    );
    loop {
        let loop_start = Instant::now();
        process_commands(&cmd_rx, &mut association, &mut next_stream_id, &mut pending_writes);
        let _ = write_pending_bytes(&mut association, &mut pending_writes);
        let sleep_duration = association.poll_timeout()
            .map(|deadline| {
                if deadline > loop_start {
                    deadline.duration_since(loop_start).min(max_sleep)
                } else {
                    Duration::from_millis(0)
                }
            })
            .unwrap_or(max_sleep);
        match udp_rx.recv_timeout(sleep_duration) {
            Ok(bytes) => {
                let now = Instant::now();
                process_single_udp_packet(&mut endpoint, &mut association, bytes, now);
                while let Ok(bytes) = udp_rx.try_recv() {
                    process_single_udp_packet(&mut endpoint, &mut association, bytes, now);
                }
                let _ = write_pending_bytes(&mut association, &mut pending_writes);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        let now = Instant::now();
        process_timeouts(&mut association, now);
        process_events(&mut association, &evt_tx);
        send_transmit_via_udp(&mut association, &udp_tx, now);
    }
}