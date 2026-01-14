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
        }
    }

    pub fn borrow_buffer(&mut self) -> BorrowedBuffer{
        if let Ok(buffer) = self.receiver.try_recv(){
            BorrowedBuffer::new(buffer, self.sender.clone())
        } else {
            let buffer = self.pool.pop().unwrap_or_else(|| vec![0u8; 1024]);
            BorrowedBuffer::new(buffer, self.sender.clone())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MessageType {
    SRTP(usize),
    SRTCP(usize),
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
        mut reader: UdpSocket,
    ) -> Self{
        let shutdown_signal = Arc::new(RwLock::new(false));
        let shutdown_signal_clone = shutdown_signal.clone();

        let handle = std::thread::spawn(move || {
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
                        borrowed_buffer.set_len(bytes_read);
                        let data = borrowed_buffer.get_data();
                        if let Some(message_type) = demultiplexing_function(data) {
                            if let Some(sender) = map.get(&message_type) {
                                let _ = sender.send(borrowed_buffer);
                            }
                        }
                    }
                    Err(_) => {
                        break;
                    }
                }
            }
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


fn demultiplexing_function(data: &[u8]) -> Option<MessageType>{
    if data.len() < 2 {
        return None;
    }
    
    let payload_type = data[1];
    
    match payload_type {
        200..=206 => {
            if data.len() >= 8 {
                let ssrc = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
                Some(MessageType::SRTCP(ssrc as usize))
            } else {
                Some(MessageType::SRTCP(0))
            }
        },
        0..=127 => {
            if data.len() >= 12 {
                let ssrc = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
                Some(MessageType::SRTP(ssrc as usize))
            } else {
                Some(MessageType::SRTP(0))
            }
        },
        128..=191 => Some(MessageType::SCTP),
        _ => None,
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

