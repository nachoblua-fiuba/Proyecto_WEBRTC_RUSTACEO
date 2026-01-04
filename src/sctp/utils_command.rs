use std::sync::mpsc::Sender;
use sctp_proto::{Association, PayloadProtocolIdentifier};
use std::collections::VecDeque;
use crate::sctp::network_protocol::PendingWrite;
use crate::sctp::errors::FileHandlerError;
use crate::config::utils::load_u8_or_default;

pub fn handle_open_stream(
    association: &mut Association,
    next_stream_id: &mut u16,
    response_tx: Sender<Result<u16, FileHandlerError<()>>>,
) {
    let stream_id = *next_stream_id;
    *next_stream_id = next_stream_id.wrapping_add(2);

    match association.open_stream(
        stream_id,
        PayloadProtocolIdentifier::Binary,
    ) {
        Ok(_stream) => {
            let _ = response_tx.send(Ok(stream_id));
        }
        Err(e) => {
            let _ = response_tx.send(Err(e.into()));
        }
    }
}

pub fn write_pending_bytes(
    association: &mut Association,
    pending: &mut VecDeque<PendingWrite>,
) -> Result<(), FileHandlerError<()>> {
    if pending.is_empty() {
        return Ok(());
    }
    let mut blocked_streams = std::collections::HashSet::new();
    let initial_len = pending.len();
    let mut processed = 0;
    while processed < initial_len && !pending.is_empty() {
        processed += 1;
        let mut pw = pending.pop_front().unwrap();
        let stream_id = pw.stream_id();
        if blocked_streams.contains(&stream_id) {
            pending.push_back(pw);
            continue;
        }
        let mut stream = association.stream(stream_id)?;
        if !stream.is_writable() {
            blocked_streams.insert(stream_id);
            pending.push_back(pw);
            continue;
        }
        let written = stream.write(pw.remaining())?;
        if written == 0 {
            blocked_streams.insert(stream_id);
            pending.push_back(pw);
            continue;
        }
        pw.advance(written);
        if !pw.is_complete() {
            pending.push_front(pw);
        }
    }
    Ok(())
}

pub fn handle_write_stream(
    association: &mut Association,
    pending: &mut VecDeque<PendingWrite>,
    stream_id: u16,
    data: Vec<u8>,
) -> Result<(), FileHandlerError<()>> {
    let mut stream = association.stream(stream_id)?;

    if !stream.is_writable() {
        pending.push_back(PendingWrite::new(stream_id, data));
        return Ok(());
    }

    let written = stream.write(&data)?;

    if written == 0 {
        return Err(FileHandlerError::InitializationFailed(
            "stream closed while writing".into(),
        ));
    }
    if written < data.len() {
        pending.push_back(PendingWrite::new_with_offset(
            stream_id,
            data,
            written,
        ));
    }
    Ok(())
}

pub fn handle_close_stream(
    association: &mut Association,
    pending_writes: &mut VecDeque<PendingWrite>,
    stream_id: u16,
) -> Result<(), FileHandlerError<()>> {
    pending_writes.retain(|pw| pw.stream_id() != stream_id);
    if let Ok(mut stream) = association.stream(stream_id) {
        let _ = stream.finish();
        let _ = stream.stop();
    }
    Ok(())
}


pub fn create_stream_finished_signal() -> Vec<u8> {
    let signal = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);
    vec![signal]
}