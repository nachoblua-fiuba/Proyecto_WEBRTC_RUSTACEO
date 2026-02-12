use std::{net::UdpSocket, sync::{Arc, RwLock,}};

pub struct BorrowedBuffer{
    buffer: Option<Vec<u8>>,
    len: usize,
    return_channel: std::sync::mpsc::Sender<Vec<u8>>,
}

impl BorrowedBuffer{
    pub fn new(buffer: Vec<u8>, return_channel: std::sync::mpsc::Sender<Vec<u8>>) -> Self{
        Self{
            buffer: Some(buffer),
            len: 0,
            return_channel,
        }
    }

    pub fn get_data(&self) -> &[u8]{
        &self.buffer.as_ref().unwrap()[..self.len]
    }

    pub fn get_buffer_mut(&mut self) -> &mut [u8]{
        self.buffer.as_mut().unwrap().as_mut_slice()
    }

    pub fn set_len(&mut self, len: usize) {
        self.len = len;
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for BorrowedBuffer{
    fn drop(&mut self) {
        let _ = self.return_channel.send(self.buffer.take().unwrap());
    }
}

pub struct ConcurrentBufferPool{
    pool: Vec<Vec<u8>>,
    sender: std::sync::mpsc::Sender<Vec<u8>>,
    receiver: std::sync::mpsc::Receiver<Vec<u8>>,
    initial_pool_size: usize,
    total_borrowed: Arc<std::sync::atomic::AtomicUsize>,
    pool_exhausted_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl ConcurrentBufferPool{
    pub fn new(buffer_size: usize, pool_size: usize) -> Self{
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut pool = Vec::with_capacity(pool_size);
        for _ in 0..pool_size{
            pool.push(vec![0u8; buffer_size]);
        }
        Self{
            pool,
            sender,
            receiver,
            initial_pool_size: pool_size,
            total_borrowed: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            pool_exhausted_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub fn borrow_buffer(&mut self) -> BorrowedBuffer{
        self.total_borrowed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        
        if let Ok(buffer) = self.receiver.try_recv(){
            BorrowedBuffer::new(buffer, self.sender.clone())
        } else if let Some(buffer) = self.pool.pop() {
            BorrowedBuffer::new(buffer, self.sender.clone())
        } else {
            // Pool exhausted - allocate new buffer
            let count = self.pool_exhausted_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if count % 100 == 0 {
                let logger = crate::logger::logger::Logger::new("BUFFER-POOL", "media_call.log");
                logger.error(&format!("BUFFER POOL EXHAUSTED {} times! total_borrowed={}", 
                    count, self.total_borrowed.load(std::sync::atomic::Ordering::Relaxed)));
            }
            BorrowedBuffer::new(vec![0u8; 1024], self.sender.clone())
        }
    }
    
    pub fn get_stats(&self) -> (usize, usize, usize) {
        // returns: (initial_size, exhausted_count, total_borrowed)
        (
            self.initial_pool_size,
            self.pool_exhausted_count.load(std::sync::atomic::Ordering::Relaxed),
            self.total_borrowed.load(std::sync::atomic::Ordering::Relaxed),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MessageType {
    SRTP(u32),
    SRTCP,
    //SRTCP(u32),
    SCTP,
}

pub struct ReaderDemultiplexerThread{
    handle: Option<std::thread::JoinHandle<()>>,
    shutdown_signal: Arc<RwLock<bool>>,
}

impl ReaderDemultiplexerThread{
    pub fn new(
        mut buffer_pool: ConcurrentBufferPool,
        map: std::collections::HashMap<MessageType, std::sync::mpsc::Sender<BorrowedBuffer>>,
        demultiplexing_function: fn(&[u8]) -> Option<MessageType>,
        reader: UdpSocket,
    ) -> Self{
        let shutdown_signal = Arc::new(RwLock::new(false));
        let shutdown_signal_clone = shutdown_signal.clone();

        let handle = std::thread::spawn(move || {
            let logger = crate::logger::logger::Logger::new("DEMUX", "media_call.log");
            let mut packets_received = 0u64;
            let mut packets_sent = 0u64;
            let mut send_failures = 0u64;
            let mut last_log = std::time::Instant::now();
            
            loop {
                {
                    let shutdown = shutdown_signal_clone.read().unwrap();
                    if *shutdown {
                        break;
                    }
                }
                
                let mut borrowed_buffer = (&mut buffer_pool).borrow_buffer();
                let buffer = borrowed_buffer.get_buffer_mut();
                match reader.recv(buffer) {
                    Ok(bytes_read) => {
                        packets_received += 1;
                        borrowed_buffer.set_len(bytes_read);
                        let data = borrowed_buffer.get_data();
                        if let Some(message_type) = demultiplexing_function(data) {
                            if let Some(sender) = map.get(&message_type) {
                                match sender.send(borrowed_buffer) {
                                    Ok(_) => packets_sent += 1,
                                    Err(_) => {
                                        send_failures += 1;
                                        if send_failures % 100 == 0 {
                                            logger.error(&format!("Channel send failed {} times! recv={} sent={}",
                                                send_failures, packets_received, packets_sent));
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock 
                               || e.kind() == std::io::ErrorKind::TimedOut => {
                        continue;
                    }
                    Err(e) => {
                        logger.error(&format!("Socket error: {}", e));
                        break;
                    }
                }
                
                // Log stats every 5 seconds
                if last_log.elapsed().as_secs() >= 5 {
                    let (pool_size, exhausted, borrowed) = buffer_pool.get_stats();
                    logger.info(&format!("DEMUX STATS: recv={} sent={} failures={} | Pool: size={} exhausted={} borrowed={}",
                        packets_received, packets_sent, send_failures, pool_size, exhausted, borrowed));
                    last_log = std::time::Instant::now();
                }
            }
            
            logger.info(&format!("DEMUX SHUTDOWN: total recv={} sent={} failures={}",
                packets_received, packets_sent, send_failures));
        });

        Self{
            handle:Some(handle),
            shutdown_signal,
        }
    }
}

impl Drop for ReaderDemultiplexerThread{
    fn drop(&mut self) {
        {
            let mut shutdown = self.shutdown_signal.write().unwrap();
            *shutdown = true;
        }
        let _ = self.handle.take().unwrap().join();
    }
}


pub fn demultiplexing_function(data: &[u8]) -> Option<MessageType>{
    if data.len() < 2 {
        return None;
    }
    
    let first_byte = data[0];
    
    // DTLS record detection (SCTP runs inside DTLS)
    // DTLS content types: 20=ChangeCipherSpec, 21=Alert, 22=Handshake, 23=ApplicationData, 24=Heartbeat, 25=ACK
    // DTLS version bytes follow (e.g., 0xFEFD for DTLS 1.2)
    if first_byte >= 20 && first_byte <= 25 {
        return Some(MessageType::SCTP);
    }
    
    // STUN message detection (first byte 0x00 or 0x01 for binding request/response)
    // STUN messages start with 0x00 or 0x01 in the first two bits
    if (first_byte & 0xC0) == 0x00 {
        // Could be STUN - route to SCTP handler for ICE
        return Some(MessageType::SCTP);
    }
    
    // RFC 5761: Multiplexing RTP and RTCP on a single port
    // Use the second byte to distinguish between RTP and RTCP:
    // - RTCP packet types: 200-206 (SR, RR, SDES, BYE, APP, RTPFB, PSFB)
    // - RTP uses byte 1 as: Marker(1 bit) | PayloadType(7 bits)
    //   Payload types 0-127, with marker bit can give 0-255
    //
    // The trick: RTCP types 200-206 cannot be confused with RTP because:
    // - RTP with marker=0: payload types 0-127 (values 0-127)  
    // - RTP with marker=1: payload types 0-127 become 128-255
    // - RTCP: always 200-206
    // So we just check if byte 1 is in 200-206 range for RTCP
    
    let second_byte = data[1];
    
    if second_byte >= 200 && second_byte <= 206 {
        // RTCP packet
        // if data.len() >= 8 {
        //     let ssrc = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
        //     Some(MessageType::SRTCP(ssrc))
        // } else {
        //     Some(MessageType::SRTCP(0))
        // }
        Some(MessageType::SRTCP)
    } else {
        // RTP packet (payload type is in lower 7 bits, marker in MSB)
        if data.len() >= 12 {
            let ssrc = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
            Some(MessageType::SRTP(ssrc))
        } else {
            Some(MessageType::SRTP(0))
        }
    }
}

pub struct UdpSocketSender{
    handle: std::thread::JoinHandle<()>,
    sender: std::sync::mpsc::Sender<Vec<u8>>,
}

impl UdpSocketSender{
    pub fn new(socket: UdpSocket, target_addr: std::net::SocketAddr) -> Self{
        let (sender, receiver) = std::sync::mpsc::channel::<Vec<u8>>();

        let handle = std::thread::spawn(move || {
            for buffer in receiver {
                let _ = socket.send_to(&buffer, target_addr);
            }
        });

        Self{
            handle,
            sender,
        }
    }

    pub fn request_sender(&self) -> std::sync::mpsc::Sender<Vec<u8>>{
        self.sender.clone()
    }
}

