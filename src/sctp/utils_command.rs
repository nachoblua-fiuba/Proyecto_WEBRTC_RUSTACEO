use std::sync::mpsc::Sender;
use sctp_proto::{Association, PayloadProtocolIdentifier, Stream};
use std::collections::VecDeque;
use crate::sctp::network_protocol::PendingWrite;
use crate::sctp::errors::FileHandlerError;
use crate::config::utils::{load_u8_or_default, load_usize_or_default};
use std::sync::mpsc::SyncSender;

pub fn drain_stream_bytes(stream: &mut Stream<'_>) -> Vec<u8> {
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

    accumulated
}

pub fn send_stream_event(
    evt_tx: &SyncSender<(u16, Vec<u8>)>,
    stream_id: u16,
    data: Vec<u8>,
) {
    if !data.is_empty() {
        let _ = evt_tx.send((stream_id, data));
    }
}

pub fn handle_open_stream(
    association: &mut Association,
    next_stream_id: &mut u16,
    response_tx: Sender<Result<u16, FileHandlerError<()>>>,
) {
    let stream_id = *next_stream_id;
    eprintln!("🟡 [OPEN_STREAM] Intentando abrir stream {}", stream_id);
    
    *next_stream_id = next_stream_id.wrapping_add(2);
    
    match association.open_stream(
        stream_id,
        PayloadProtocolIdentifier::Binary,
    ) {
        Ok(mut stream) => {
            let chunk_size = load_usize_or_default("sctp", "file_chunk_size", 16 * 1024);
            if let Err(e) = stream.set_buffered_amount_low_threshold(chunk_size) {
                eprintln!("⚠️ [OPEN_STREAM] Warning: No se pudo configurar low threshold para stream {}: {:?}", 
                    stream_id, e);
            }
            eprintln!("✅ [OPEN_STREAM] Stream {} abierto exitosamente (low_threshold: {} bytes)", 
                stream_id, chunk_size);
            
            let _ = response_tx.send(Ok(stream_id));
        }
        Err(e) => {
            eprintln!("🔴 [OPEN_STREAM] ERROR abriendo stream {}: {:?}", stream_id, e);
            let _ = response_tx.send(Err(e.into()));
        }
    }
}

pub fn handle_close_stream(
    association: &mut Association,
    pending_writes: &mut VecDeque<PendingWrite>,
    stream_id: u16,
) -> Result<(), FileHandlerError<()>> {
    pending_writes.retain(|pw| pw.stream_id() != stream_id);
    if let Ok(mut stream) = association.stream(stream_id) {
        let _ = drain_stream_bytes(&mut stream);
        let _ = stream.finish();
        //let _ = stream.stop();
        println!("[handle_close_stream] Stream {} marcado como finished", stream_id);
    }
    Ok(())
}


pub fn create_stream_finished_signal() -> Vec<u8> {
    let signal = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);
    vec![signal]
}

pub fn write_pending_chunks(
    association: &mut Option<Association>,
    pending: &mut VecDeque<PendingWrite>,
) {
    let Some(assoc) = association.as_mut() else { return };

    let mut count = pending.len();
    while count > 0 {
        let mut pw = pending.pop_front().unwrap();
        count -= 1;

        if let Ok(mut stream) = assoc.stream(pw.stream_id()) {
            if stream.is_writable() {
                let remaining = pw.remaining();
                if let Ok(n) = stream.write(remaining) {
                    pw.advance(n);
                }
            }
        }
        if !pw.is_done() {
            pending.push_back(pw);
        }
    }
}

pub fn handle_write_stream_single(
    association: &mut Association,
    pending: &mut VecDeque<PendingWrite>,
    stream_id: u16,
    data: Vec<u8>,
) -> Result<(), FileHandlerError<()>> {
    let mut stream = association.stream(stream_id)?;

    if !stream.is_writable() {
        pending.push_back(PendingWrite::new_single(stream_id, data));
        return Ok(());
    }

    match stream.write(&data) {
        Ok(n) if n == data.len() => {
            Ok(())
        }
        Ok(n) => {
            pending.push_back(PendingWrite::new_partial(stream_id, data, n));
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}