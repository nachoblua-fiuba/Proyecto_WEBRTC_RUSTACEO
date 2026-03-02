use std::sync::{Arc, RwLock};

/// buffer prestado de un pool con devolucion automatica
pub struct BorrowedBuffer {
    buffer: Option<Vec<u8>>,
    len: usize,
    return_channel: std::sync::mpsc::Sender<Vec<u8>>,
}

impl BorrowedBuffer {
    /// crea un nuevo buffer prestado
    pub fn new(buffer: Vec<u8>, return_channel: std::sync::mpsc::Sender<Vec<u8>>) -> Self {
        Self {
            buffer: Some(buffer),
            len: 0,
            return_channel,
        }
    }

    /// retorna los datos validos del buffer
    pub fn get_data(&self) -> &[u8] {
        &self.buffer.as_ref().unwrap()[..self.len]
    }

    /// retorna el buffer completo para escritura
    pub fn get_buffer_mut(&mut self) -> &mut [u8] {
        self.buffer.as_mut().unwrap().as_mut_slice()
    }

    /// establece la longitud de datos validos
    pub fn set_len(&mut self, len: usize) {
        self.len = len;
    }

    /// retorna la longitud de datos validos
    pub fn len(&self) -> usize {
        self.len
    }

    /// verifica si el buffer esta vacio
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for BorrowedBuffer {
    fn drop(&mut self) {
        let _ = self.return_channel.send(self.buffer.take().unwrap());
    }
}

/// pool de buffers concurrente para reutilizacion eficiente de memoria
pub struct ConcurrentBufferPool {
    pool: Vec<Vec<u8>>,
    sender: std::sync::mpsc::Sender<Vec<u8>>,
    receiver: std::sync::mpsc::Receiver<Vec<u8>>,
    initial_pool_size: usize,
    total_borrowed: Arc<std::sync::atomic::AtomicUsize>,
    pool_exhausted_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl ConcurrentBufferPool {
    /// crea un nuevo pool con el tamano de buffer y cantidad especificados
    pub fn new(buffer_size: usize, pool_size: usize) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut pool = Vec::with_capacity(pool_size);
        for _ in 0..pool_size {
            pool.push(vec![0u8; buffer_size]);
        }
        Self {
            pool,
            sender,
            receiver,
            initial_pool_size: pool_size,
            total_borrowed: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            pool_exhausted_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// toma prestado un buffer del pool
    pub fn borrow_buffer(&mut self) -> BorrowedBuffer {
        self.total_borrowed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        if let Ok(buffer) = self.receiver.try_recv() {
            BorrowedBuffer::new(buffer, self.sender.clone())
        } else if let Some(buffer) = self.pool.pop() {
            BorrowedBuffer::new(buffer, self.sender.clone())
        } else {
            // Pool exhausta, crear nuevo buffer y contar exhaustiones
            let count = self
                .pool_exhausted_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if count.is_multiple_of(100) {
                let logger = crate::logging::logger::Logger::new("BUFFER-POOL", "media_call.log");
                logger.error(&format!(
                    "BUFFER POOL EXHAUSTED {} times! total_borrowed={}",
                    count,
                    self.total_borrowed
                        .load(std::sync::atomic::Ordering::Relaxed)
                ));
            }
            BorrowedBuffer::new(vec![0u8; 1024], self.sender.clone())
        }
    }

    /// retorna estadisticas del pool (tamano inicial, exhaustiones, prestamos totales)
    pub fn get_stats(&self) -> (usize, usize, usize) {
        // returns: (initial_size, exhausted_count, total_borrowed)
        (
            self.initial_pool_size,
            self.pool_exhausted_count
                .load(std::sync::atomic::Ordering::Relaxed),
            self.total_borrowed
                .load(std::sync::atomic::Ordering::Relaxed),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn test_borrowed_buffer_new_and_get_data() {
        let (tx, _rx) = mpsc::channel();
        let data = vec![1u8, 2, 3, 4, 5];
        let mut buffer = BorrowedBuffer::new(data, tx);

        // Inicialmente len es 0
        assert_eq!(buffer.len(), 0);
        assert!(buffer.is_empty());
        assert_eq!(buffer.get_data(), &[]);

        // Setear len y verificar get_data
        buffer.set_len(3);
        assert_eq!(buffer.len(), 3);
        assert!(!buffer.is_empty());
        assert_eq!(buffer.get_data(), &[1, 2, 3]);
    }

    #[test]
    fn test_borrowed_buffer_get_buffer_mut() {
        let (tx, _rx) = mpsc::channel();
        let data = vec![0u8; 10];
        let mut buffer = BorrowedBuffer::new(data, tx);

        // Escribir en el buffer
        let buf_mut = buffer.get_buffer_mut();
        buf_mut[0] = 0xAA;
        buf_mut[1] = 0xBB;
        buf_mut[2] = 0xCC;

        buffer.set_len(3);
        assert_eq!(buffer.get_data(), &[0xAA, 0xBB, 0xCC]);
    }

    #[test]
    fn test_borrowed_buffer_returns_on_drop() {
        let (tx, rx) = mpsc::channel();
        let original_data = vec![42u8; 100];

        {
            let mut buffer = BorrowedBuffer::new(original_data, tx);
            assert_eq!(buffer.get_buffer_mut().len(), 100);
            // buffer se dropea aquí
        }

        // El buffer deberia haber sido devuelto al canal
        let returned = rx.try_recv();
        assert!(returned.is_ok());
        assert_eq!(returned.unwrap().len(), 100);
    }

    #[test]
    fn test_buffer_pool_creation() {
        let pool = ConcurrentBufferPool::new(1024, 5);
        let (initial, exhausted, borrowed) = pool.get_stats();

        assert_eq!(initial, 5);
        assert_eq!(exhausted, 0);
        assert_eq!(borrowed, 0);
    }

    #[test]
    fn test_buffer_pool_borrow_returns_buffer() {
        let mut pool = ConcurrentBufferPool::new(256, 3);

        let mut buffer = pool.borrow_buffer();
        assert_eq!(buffer.get_buffer_mut().len(), 256);

        let (_, exhausted, borrowed) = pool.get_stats();
        assert_eq!(exhausted, 0);
        assert_eq!(borrowed, 1);
    }

    #[test]
    fn test_buffer_pool_recycles_buffers() {
        let mut pool = ConcurrentBufferPool::new(128, 2);

        // Pedir buffer, escribir algo, y devolverlo
        {
            let mut buffer = pool.borrow_buffer();
            buffer.get_buffer_mut()[0] = 0xFF;
        }

        // Pedir otro - deberia reciclar el anterior
        let mut buffer2 = pool.borrow_buffer();
        // El buffer reciclado deberia tener el valor escrito
        assert_eq!(buffer2.get_buffer_mut()[0], 0xFF);

        let (_, exhausted, borrowed) = pool.get_stats();
        assert_eq!(exhausted, 0);
        assert_eq!(borrowed, 2);
    }

    #[test]
    fn test_buffer_pool_exhaustion_creates_new_buffer() {
        let mut pool = ConcurrentBufferPool::new(64, 2);

        // Pedir mas buffers de los que hay en el pool
        let _b1 = pool.borrow_buffer();
        let _b2 = pool.borrow_buffer();
        let _b3 = pool.borrow_buffer(); // Este deberia agotar el pool

        let (_, exhausted, borrowed) = pool.get_stats();
        assert_eq!(exhausted, 1);
        assert_eq!(borrowed, 3);
    }

    #[test]
    fn test_buffer_pool_multiple_exhaustions() {
        let mut pool = ConcurrentBufferPool::new(32, 1);

        // Mantener referencias para prevenir reciclaje
        let mut buffers = Vec::new();
        for _ in 0..5 {
            buffers.push(pool.borrow_buffer());
        }

        let (initial, exhausted, borrowed) = pool.get_stats();
        assert_eq!(initial, 1);
        assert_eq!(exhausted, 4); // 4 exhausts (5 pedidos - 1 en pool)
        assert_eq!(borrowed, 5);
    }

    #[test]
    fn test_check_shutdown_initially_false() {
        let shutdown_lock = Arc::new(RwLock::new(false));
        assert!(!check_shutdown(&shutdown_lock));
    }

    #[test]
    fn test_trigger_shutdown_sets_true() {
        let shutdown_lock = Arc::new(RwLock::new(false));

        trigger_shutdown(&shutdown_lock);

        assert!(check_shutdown(&shutdown_lock));
    }

    #[test]
    fn test_shutdown_multiple_triggers() {
        let shutdown_lock = Arc::new(RwLock::new(false));

        // Triggear varias veces no deberia causar problemas
        trigger_shutdown(&shutdown_lock);
        trigger_shutdown(&shutdown_lock);
        trigger_shutdown(&shutdown_lock);

        assert!(check_shutdown(&shutdown_lock));
    }

    #[test]
    fn test_shutdown_shared_across_threads() {
        let shutdown_lock = Arc::new(RwLock::new(false));
        let shutdown_clone = Arc::clone(&shutdown_lock);

        // Verificar que esta en false
        assert!(!check_shutdown(&shutdown_lock));

        // Trigger desde otra "perspectiva" (simula otro thread)
        trigger_shutdown(&shutdown_clone);

        // Verificar que el original ve el cambio
        assert!(check_shutdown(&shutdown_lock));
    }
}
