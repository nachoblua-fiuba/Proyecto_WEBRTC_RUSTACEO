use std::sync::{Arc, RwLock};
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
            // Pool exhausta, crear nuevo buffer y contar exhaustiones
            let count = self.pool_exhausted_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if count % 100 == 0 {
                let logger = crate::logging::logger::Logger::new("BUFFER-POOL", "media_call.log");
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

/// verificar si se ha senalado shutdown
pub fn check_shutdown(shutdown_lock: &Arc<RwLock<bool>>) -> bool {
    shutdown_lock.read().map(|lock| *lock).unwrap_or(false)
}

/// disparar senal de shutdown
pub fn trigger_shutdown(shutdown_lock: &Arc<RwLock<bool>>) {
    if let Ok(mut lock) = shutdown_lock.write() {
        *lock = true;
    }
}