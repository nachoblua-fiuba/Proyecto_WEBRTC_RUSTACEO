use crate::config::utils::{
    load_int_or_default, load_u8_or_default, load_u16_or_default, load_u32_or_default,
    load_usize_or_default,
};
use crate::sctp::errors::FileHandlerError;
use sctp_proto::{
    Association, AssociationEvent, Event, PayloadProtocolIdentifier, Stream, StreamEvent,
    TransportConfig,
};
use std::sync::mpsc::Sender;
use std::sync::mpsc::SyncSender;

/// Lee todos los bytes disponibles de un stream SCTP y los acumula en un buffer.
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

/// Envía datos de un stream al canal de eventos si el buffer no está vacío.
pub fn send_stream_event(evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16, data: Vec<u8>) {
    if !data.is_empty() {
        let _ = evt_tx.send((stream_id, data));
    }
}

/// Lee todos los datos disponibles de un stream SCTP y los envía al canal
pub fn drain_stream(stream: &mut Stream<'_>, evt_tx: &SyncSender<(u16, Vec<u8>)>, stream_id: u16) {
    let accumulated = drain_stream_bytes(stream);
    if accumulated.is_empty() {
        let _ = evt_tx.send((stream_id, create_stream_finished_signal()));
    }
    send_stream_event(evt_tx, stream_id, accumulated);
}

/// Abre un nuevo stream SCTP binario y notifica el resultado a través de `response_tx`.
pub fn handle_open_stream(
    association: &mut Association,
    next_stream_id: &mut u16,
    response_tx: Sender<Result<u16, FileHandlerError<()>>>,
) {
    let stream_id = *next_stream_id;

    *next_stream_id = next_stream_id.wrapping_add(2);

    match association.open_stream(stream_id, PayloadProtocolIdentifier::Binary) {
        Ok(mut stream) => {
            let chunk_size = load_usize_or_default("sctp", "file_chunk_size", 16 * 1024);
            if let Err(e) = stream.set_buffered_amount_low_threshold(chunk_size) {
                eprintln!(
                    "⚠️ [OPEN_STREAM] Warning: No se pudo configurar low threshold para stream {}: {:?}",
                    stream_id, e
                );
            }

            let _ = response_tx.send(Ok(stream_id));
        }
        Err(e) => {
            eprintln!(
                "🔴 [OPEN_STREAM] ERROR abriendo stream {}: {:?}",
                stream_id, e
            );
            let _ = response_tx.send(Err(e.into()));
        }
    }
}

/// Cierra un stream SCTP drenando los datos pendientes y marcándolo como terminado.
pub fn handle_close_stream(
    association: &mut Association,
    stream_id: u16,
) -> Result<(), FileHandlerError<()>> {
    if let Ok(mut stream) = association.stream(stream_id) {
        let _ = drain_stream_bytes(&mut stream);
        let _ = stream.finish();
    }
    Ok(())
}

/// Construye la señal de stream finalizado.
pub fn create_stream_finished_signal() -> Vec<u8> {
    let signal = load_u8_or_default("sctp", "file_message_type_cancel", 0x14);
    vec![signal]
}

/// Escribe datos en un stream SCTP existente en una sola operación.
pub fn handle_write_stream_single(
    association: &mut Association,
    stream_id: u16,
    data: Vec<u8>,
) -> Result<(), FileHandlerError<()>> {
    let mut stream = association.stream(stream_id)?;

    match stream.write(&data) {
        Ok(_) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Procesa un evento de asociación SCTP y despacha los eventos de stream resultantes.
pub fn handle_association_event(
    association: &mut Option<Association>,
    ev: AssociationEvent,
    evt_tx: &SyncSender<(u16, Vec<u8>)>,
) {
    if let Some(assoc) = association.as_mut() {
        assoc.handle_event(ev);
        while let Some(event) = assoc.poll() {
            match event {
                Event::Stream(StreamEvent::Opened) => {}
                Event::Stream(StreamEvent::Readable { id }) => {
                    if let Ok(mut stream) = assoc.stream(id) {
                        drain_stream(&mut stream, evt_tx, id);
                    }
                }
                Event::Stream(StreamEvent::Finished { id }) => {
                    let _ = evt_tx.send((id, create_stream_finished_signal()));
                }
                Event::Stream(StreamEvent::BufferedAmountLow { id }) => {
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

/// Carga la configuración de transporte SCTP desde la sección `[sctp]`.
pub fn load_transport_config() -> TransportConfig {
    TransportConfig::default()
        .with_max_receive_buffer_size(load_u32_or_default(
            "sctp",
            "max_receive_buffer_size",
            2_000_000,
        ))
        .with_max_message_size(load_u32_or_default("sctp", "max_message_size", 2_000_000))
        .with_max_num_outbound_streams(load_u16_or_default("sctp", "max_num_outbound_streams", 100))
        .with_max_num_inbound_streams(load_u16_or_default("sctp", "max_num_inbound_streams", 100))
        .with_rto_initial_ms(load_int_or_default("sctp", "rto_initial_ms", 10))
        .with_rto_min_ms(load_int_or_default("sctp", "rto_min_ms", 5))
        .with_rto_max_ms(load_int_or_default("sctp", "rto_max_ms", 50))
}
