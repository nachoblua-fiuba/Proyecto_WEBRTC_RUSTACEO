use std::{
    net::UdpSocket,
    sync::{Arc, RwLock},
    time::Duration,
};

use crate::media_capture_and_processing::utils::{self, BorrowedBuffer, ConcurrentBufferPool};

/// tipos de mensajes que pueden ser demultiplexados
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MessageType {
    SRTP(u32),
    SRTCP,
    //SRTCP(u32),
    SCTP,
}

/// thread que demultiplexa paquetes udp segun su tipo
pub struct UdpSocketDemultiplexerThread {
    handle: Option<std::thread::JoinHandle<()>>,
    shutdown_signal: Arc<RwLock<bool>>,
}

/// funcion auxiliar que ejecuta el loop de demultiplexado
fn demultiplexer_thread_loop(
    mut buffer_pool: ConcurrentBufferPool,
    map: std::collections::HashMap<MessageType, std::sync::mpsc::Sender<BorrowedBuffer>>,
    demultiplexing_fn: fn(&[u8]) -> Option<MessageType>,
    reader: UdpSocket,
    inactivity_timeout: Option<Duration>,
    shutdown_signal: Arc<RwLock<bool>>,
) {
    let logger = crate::logging::logger::Logger::new("DEMUX", "media_call.log");
    let mut packets_received = 0u64;
    let mut packets_sent = 0u64;
    let mut send_failures = 0u64;
    let mut last_log = std::time::Instant::now();
    let mut last_packet_time = std::time::Instant::now();

    loop {
        if utils::check_shutdown(&shutdown_signal) {
            logger.info("Shutdown signal received, exiting demultiplexer thread.");
            break;
        }

        let mut borrowed_buffer = buffer_pool.borrow_buffer();
        let buffer = borrowed_buffer.get_buffer_mut();
        match reader.recv(buffer) {
            Ok(bytes_read) => {
                last_packet_time = std::time::Instant::now();
                packets_received += 1;
                borrowed_buffer.set_len(bytes_read);
                let data = borrowed_buffer.get_data();
                if let Some(message_type) = demultiplexing_fn(data)
                    && let Some(sender) = map.get(&message_type)
                {
                    match sender.send(borrowed_buffer) {
                        Ok(_) => packets_sent += 1,
                        Err(_) => {
                            send_failures += 1;
                            if send_failures.is_multiple_of(100) {
                                logger.error(&format!(
                                    "Channel send failed {} times! recv={} sent={}",
                                    send_failures, packets_received, packets_sent
                                ));
                            }
                        }
                    }
                }
            }
            Err(ref e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                // Check if inactivity timeout exceeded
                if let Some(timeout) = inactivity_timeout
                    && last_packet_time.elapsed() > timeout
                {
                    logger.info(&format!(
                        "Inactivity timeout ({:?}) reached, triggering shutdown.",
                        timeout
                    ));
                    utils::trigger_shutdown(&shutdown_signal);
                    break;
                }
                continue;
            }
            Err(e) => {
                logger.error(&format!("Socket error: {}", e));
                break;
            }
        }

        // Log stats cada 5 segundos
        if last_log.elapsed().as_secs() >= 5 {
            let (pool_size, exhausted, borrowed) = buffer_pool.get_stats();
            logger.info(&format!(
                "DEMUX STATS: recv={} sent={} failures={} | Pool: size={} exhausted={} borrowed={}",
                packets_received, packets_sent, send_failures, pool_size, exhausted, borrowed
            ));
            last_log = std::time::Instant::now();
        }
    }

    logger.info(&format!(
        "DEMUX SHUTDOWN: total recv={} sent={} failures={}",
        packets_received, packets_sent, send_failures
    ));
}

impl UdpSocketDemultiplexerThread {
    /// crea un nuevo thread de demultiplexado con la configuracion especificada
    pub fn new(
        buffer_pool: ConcurrentBufferPool,
        map: std::collections::HashMap<MessageType, std::sync::mpsc::Sender<BorrowedBuffer>>,
        demultiplexing_fn: fn(&[u8]) -> Option<MessageType>,
        reader: UdpSocket,
        inactivity_timeout: Option<Duration>,
    ) -> Self {
        let shutdown_signal = Arc::new(RwLock::new(false));
        let shutdown_signal_clone = shutdown_signal.clone();

        let _ = reader.set_read_timeout(inactivity_timeout);

        let handle = std::thread::spawn(move || {
            demultiplexer_thread_loop(
                buffer_pool,
                map,
                demultiplexing_fn,
                reader,
                inactivity_timeout,
                shutdown_signal_clone,
            )
        });

        Self {
            handle: Some(handle),
            shutdown_signal,
        }
    }

    /// retorna una referencia a la senal de shutdown compartida
    pub fn get_shutdown_signal(&self) -> Arc<RwLock<bool>> {
        self.shutdown_signal.clone()
    }
}

impl Drop for UdpSocketDemultiplexerThread {
    fn drop(&mut self) {
        {
            let mut shutdown = self.shutdown_signal.write().unwrap();
            *shutdown = true;
        }
        let _ = self.handle.take().unwrap().join();
    }
}

/// determina el tipo de mensaje a partir de los datos del paquete
pub fn demultiplexing_function(data: &[u8]) -> Option<MessageType> {
    if data.len() < 2 {
        return None;
    }

    let first_byte = data[0];

    // DTLS (20-63) y SCTP (0-3, 4-19, 64-127)
    if (20..=25).contains(&first_byte) {
        return Some(MessageType::SCTP);
    }

    if (first_byte & 0xC0) == 0x00 {
        // Podria ser STUN - se lo mandamos a sctp handler
        return Some(MessageType::SCTP);
    }

    let second_byte = data[1];

    if (200..=206).contains(&second_byte) {
        Some(MessageType::SRTCP)
    } else if data.len() >= 12 {
        let ssrc = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
        Some(MessageType::SRTP(ssrc))
    } else {
        Some(MessageType::SRTP(0))
    }
}

/// thread que multiplexa paquetes hacia un socket udp
pub struct UdpSocketMultiplexerThread {
    _handle: std::thread::JoinHandle<()>,
    sender: std::sync::mpsc::Sender<Vec<u8>>,
    shutdown_signal: Arc<RwLock<bool>>,
}

impl UdpSocketMultiplexerThread {
    /// crea un nuevo thread de multiplexado hacia la direccion especificada
    pub fn new(
        socket: UdpSocket,
        target_addr: std::net::SocketAddr,
        shutdown_signal: Option<Arc<RwLock<bool>>>,
    ) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel::<Vec<u8>>();
        let shutdown_signal = shutdown_signal.unwrap_or_else(|| Arc::new(RwLock::new(false)));
        let shutdown_signal_clone = shutdown_signal.clone();
        let _handle = std::thread::spawn(move || {
            for buffer in receiver {
                if utils::check_shutdown(&shutdown_signal_clone) {
                    break;
                }
                let _ = socket.send_to(&buffer, target_addr);
            }
        });

        Self {
            _handle,
            sender,
            shutdown_signal,
        }
    }

    /// retorna un sender para enviar paquetes al socket
    pub fn request_sender(&self) -> std::sync::mpsc::Sender<Vec<u8>> {
        self.sender.clone()
    }

    /// retorna una referencia a la senal de shutdown compartida
    pub fn get_shutdown_signal(&self) -> Arc<RwLock<bool>> {
        self.shutdown_signal.clone()
    }
}
