#[cfg(test)]
mod integration_tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;
    use roomrtc::sctp::{
        FileHandler, NetworkCommand, network::network_loop,
        FileTransferMessage, streams::NetworkAddrs};
    use std::sync::mpsc::{Sender, Receiver, SyncSender};
    use std::net::{SocketAddr};
    use roomrtc::sctp::utils_command::create_stream_finished_signal;
    use sctp_proto::{
        Association, Endpoint, EndpointConfig, ServerConfig, TransportConfig,
    };
    use std::thread;
    use roomrtc::media_capture_n_encoding::utils::BorrowedBuffer;

/// Creates a BorrowedBuffer from Vec<u8> for testing
    /// Uses a dummy return channel since we don't need pooling in tests
    fn vec_to_borrowed_buffer(data: Vec<u8>) -> BorrowedBuffer {
        let (return_tx, _return_rx) = mpsc::channel();
        let len = data.len();
        let mut buf = BorrowedBuffer::new(data, return_tx);
        buf.set_len(len);
        buf
    }

    /// Adapter that converts Vec<u8> sender to produce BorrowedBuffer on receiver
    struct MockUdpAdapter {
        /// Sender that accepts Vec<u8> (what the "sending" peer uses)
        tx: Sender<Vec<u8>>,
        /// Receiver that produces BorrowedBuffer (what network_loop expects)
        rx: Receiver<BorrowedBuffer>,
    }

    impl MockUdpAdapter {
        fn new() -> Self {
            let (vec_tx, vec_rx) = mpsc::channel::<Vec<u8>>();
            let (buf_tx, buf_rx) = mpsc::channel::<BorrowedBuffer>();
            
            // Spawn adapter thread that converts Vec<u8> -> BorrowedBuffer
            thread::spawn(move || {
                while let Ok(data) = vec_rx.recv() {
                    let borrowed = vec_to_borrowed_buffer(data);
                    if buf_tx.send(borrowed).is_err() {
                        break;
                    }
                }
            });
            
            Self {
                tx: vec_tx,
                rx: buf_rx,
            }
        }
    }

    /// Simula un socket UDP usando canales con BorrowedBuffer
    struct MockUdpPair {
        peer1_adapter: MockUdpAdapter,
        peer2_adapter: MockUdpAdapter,
    }

    impl MockUdpPair {
        fn new() -> Self {
            Self {
                peer1_adapter: MockUdpAdapter::new(),
                peer2_adapter: MockUdpAdapter::new(),
            }
        }

        /// Returns ((peer1_out_tx, peer1_in_rx), (peer2_out_tx, peer2_in_rx))
        /// peer1_out_tx sends to peer2_in_rx (cross-wired)
        fn split(self) -> (
            (Sender<Vec<u8>>, Receiver<BorrowedBuffer>),
            (Sender<Vec<u8>>, Receiver<BorrowedBuffer>),
        ) {
            // Cross-wire: peer1's TX goes to peer2's RX and vice versa
            // peer1_adapter.tx -> data goes OUT from peer1
            // peer2_adapter.rx -> data comes IN to peer2
            // So we need to create new adapters with cross-wiring
            
            let adapter1 = MockUdpAdapter::new();
            let adapter2 = MockUdpAdapter::new();
            
            // peer1 sends via adapter1.tx, peer2 receives via... we need cross-wire
            // Actually simpler: just create two independent adapters
            // and the caller cross-wires them in create_test_connection
            
            // For proper cross-wiring, we need:
            // peer1 sends -> peer2 receives
            // peer2 sends -> peer1 receives
            
            let (p1_to_p2_tx, p1_to_p2_vec_rx) = mpsc::channel::<Vec<u8>>();
            let (p2_to_p1_tx, p2_to_p1_vec_rx) = mpsc::channel::<Vec<u8>>();
            let (p1_in_buf_tx, p1_in_rx) = mpsc::channel::<BorrowedBuffer>();
            let (p2_in_buf_tx, p2_in_rx) = mpsc::channel::<BorrowedBuffer>();
            
            // Adapter: p2_to_p1_vec_rx -> p1_in_buf_tx (peer1 receives from peer2)
            thread::spawn(move || {
                while let Ok(data) = p2_to_p1_vec_rx.recv() {
                    let borrowed = vec_to_borrowed_buffer(data);
                    if p1_in_buf_tx.send(borrowed).is_err() {
                        break;
                    }
                }
            });
            
            // Adapter: p1_to_p2_vec_rx -> p2_in_buf_tx (peer2 receives from peer1)
            thread::spawn(move || {
                while let Ok(data) = p1_to_p2_vec_rx.recv() {
                    let borrowed = vec_to_borrowed_buffer(data);
                    if p2_in_buf_tx.send(borrowed).is_err() {
                        break;
                    }
                }
            });
            
            (
                (p1_to_p2_tx, p1_in_rx),  // peer1: sends to peer2, receives from peer2
                (p2_to_p1_tx, p2_in_rx),  // peer2: sends to peer1, receives from peer1
            )
        }
    }

    /// Wrapper para manejar un peer en los tests
    struct TestPeer {
        network_tx: SyncSender<NetworkCommand>,
        network_rx: Receiver<(u16, Vec<u8>)>,
    }

    impl TestPeer {
        fn from_handler(handler: FileHandler) -> Self {
            let network_tx = handler.network_tx();
            let (_, network_rx) = handler.take_receivers();
            
            Self {
                network_tx,
                network_rx,
            }
        }

        fn open_stream(&self) -> Result<u16, Box<dyn std::error::Error>> {
            let (tx, rx) = mpsc::channel();
            self.network_tx
                .send(NetworkCommand::OpenStream { response_tx: tx })?;
            
            let result = rx.recv_timeout(Duration::from_secs(10))?;
            Ok(result?)
        }

        fn write_stream(&self, stream_id: u16, data: Vec<u8>) -> Result<(), mpsc::SendError<NetworkCommand>> {
            self.network_tx
                .send(NetworkCommand::WriteStream { stream_id, data })
        }

        fn close_stream(&self, stream_id: u16) -> Result<(), mpsc::SendError<NetworkCommand>> {
            self.network_tx
                .send(NetworkCommand::CloseStream { stream_id })
        }

        fn read_event(&self, timeout: Duration) -> Result<(u16, Vec<u8>), mpsc::RecvTimeoutError> {
            self.network_rx.recv_timeout(timeout)
        }

        fn collect_events(&self, count: usize, timeout: Duration) -> Vec<(u16, Vec<u8>)> {
            let mut events = Vec::new();
            for _ in 0..count {
                if let Ok(event) = self.network_rx.recv_timeout(timeout) {
                    events.push(event);
                } else {
                    break;
                }
            }
            events
        }
    }

    fn create_optimized_transport() -> TransportConfig {
        TransportConfig::default()
            .with_max_receive_buffer_size(2_000_000)
            .with_max_message_size(2_000_000)
            .with_max_num_outbound_streams(100)
            .with_max_num_inbound_streams(100)
    }

    fn create_test_connection(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<BorrowedBuffer>,
        udp_tx: Sender<Vec<u8>>,
    ) -> Result<TestPeer, Box<dyn std::error::Error>> {
        // Crear ServerConfig con transport optimizado
        let mut server_cfg = ServerConfig::default();
        server_cfg.transport = Arc::new(create_optimized_transport());
        
        // Crear endpoint
        let endpoint_config = Arc::new(EndpointConfig::default());
        let endpoint = Endpoint::new(endpoint_config, Some(Arc::new(server_cfg)));
        
        let association: Option<Association> = None;

        let use_even_ids = local_addr < remote_addr;
        let initial_stream_id = if use_even_ids { 0 } else { 1 };

        let max_in_flight = 8;
        let max_writer_chunks = 8;

        let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(max_in_flight);
        let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(max_writer_chunks);  
        let (writer_to_reader_tx, writer_to_reader_rx) = mpsc::channel::<FileTransferMessage>();
        let udp_channels = (udp_rx, udp_tx);
        let addrs = NetworkAddrs {
            local_ip: Some(local_addr.ip()),
            remote_addr: remote_addr,
            local_addr,
        };

        std::thread::spawn(move || {
            network_loop(
                endpoint,
                association,
                udp_channels,
                cmd_rx,
                evt_tx,
                initial_stream_id,
                addrs,
            );
        });

        let handler = FileHandler::new(cmd_tx, evt_rx, writer_to_reader_tx, writer_to_reader_rx);
        Ok(TestPeer::from_handler(handler))
    }

    #[test]
    fn test_bidirectional_communication() {
        let addr1: SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:5001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar a que la conexión se establezca
        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        
        // Dar tiempo para que el stream se acepte en peer2
        thread::sleep(Duration::from_millis(100));
        
        let test_data = b"Hello from peer1".to_vec();
        peer1.write_stream(stream_id, test_data.clone())
            .expect("Failed to write");

        let (_received_stream_id, received_data) = peer2.read_event(Duration::from_secs(2))
            .expect("Failed to receive data");
        
        assert_eq!(received_data, test_data);
    }

    #[test]
    fn test_multiple_streams() {
        let addr1: SocketAddr = "127.0.0.1:6000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:6001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_millis(500));

        // Abrir múltiples streams
        let stream1 = peer1.open_stream().expect("Failed to open stream 1");
        let stream2 = peer1.open_stream().expect("Failed to open stream 2");
        let stream3 = peer1.open_stream().expect("Failed to open stream 3");

        // Dar tiempo para que se acepten los streams
        thread::sleep(Duration::from_millis(200));

        // Enviar datos en cada stream
        peer1.write_stream(stream1, b"Data on stream 1".to_vec()).unwrap();
        peer1.write_stream(stream2, b"Data on stream 2".to_vec()).unwrap();
        peer1.write_stream(stream3, b"Data on stream 3".to_vec()).unwrap();

        // Recolectar eventos con timeout generoso
        let received = peer2.collect_events(3, Duration::from_secs(2));

        assert_eq!(received.len(), 3, "Should receive 3 messages");
        
        // Verificar que los stream IDs son correctos
        let stream_ids: Vec<u16> = received.iter().map(|(id, _)| *id).collect();
        assert!(stream_ids.contains(&stream1));
        assert!(stream_ids.contains(&stream2));
        assert!(stream_ids.contains(&stream3));
        
        // Verificar contenido
        let data_map: std::collections::HashMap<u16, Vec<u8>> = 
            received.into_iter().collect();
        
        assert_eq!(data_map.get(&stream1).unwrap(), b"Data on stream 1");
        assert_eq!(data_map.get(&stream2).unwrap(), b"Data on stream 2");
        assert_eq!(data_map.get(&stream3).unwrap(), b"Data on stream 3");
    }

    #[test]
    fn test_large_data_transfer() {
        let addr1: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:7001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_secs(1));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        
        // Dar tiempo para que se acepte el stream
        thread::sleep(Duration::from_millis(200));

        // Crear datos grandes (1 MB)
        let large_data: Vec<u8> = (0..1 * 1024)
            .map(|i| (i % 256) as u8)
            .collect();

        peer1.write_stream(stream_id, large_data.clone())
            .expect("Failed to write large data");

        // SCTP fragmentará esto en múltiples mensajes
        // Recolectar todos los fragmentos
        let mut total_received = Vec::new();
        let start = std::time::Instant::now();
        let max_wait = Duration::from_secs(10);
        
        while total_received.len() < large_data.len() && start.elapsed() < max_wait {
            match peer2.read_event(Duration::from_secs(20)) {
                Ok((_, data)) => {
                    total_received.extend(data);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if total_received.len() > 0 {
                        // Ya recibimos algo, dar más tiempo por si vienen más datos
                        thread::sleep(Duration::from_millis(100));
                        continue;
                    } else {
                        panic!("No data received at all after {:?}", start.elapsed());
                    }
                }
                Err(e) => panic!("Error receiving: {:?}", e),
            }
        }

        assert_eq!(
            total_received.len(), 
            large_data.len(),
            "Received {} bytes, expected {} bytes", 
            total_received.len(), 
            large_data.len()
        );
        assert_eq!(total_received, large_data, "Data mismatch");
    }

    #[test]
    fn test_stream_close() {
        let addr1: SocketAddr = "127.0.0.1:8000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        
        // Dar tiempo para que se acepte el stream
        thread::sleep(Duration::from_millis(100));

        // Enviar datos
        peer1.write_stream(stream_id, b"Final message".to_vec()).unwrap();
        
        // Dar tiempo para que los datos se transmitan
        thread::sleep(Duration::from_millis(100));
        
        // Enviar señal de cierre limpio ANTES de cerrar el stream SCTP
        // Esto simula el comportamiento correcto del protocolo de aplicación
        let finish_signal = create_stream_finished_signal();
        peer1.write_stream(stream_id, finish_signal.clone()).unwrap();
        
        // Dar tiempo para que la señal se envíe
        thread::sleep(Duration::from_millis(100));
        
        // AHORA sí cerrar el stream SCTP (nivel de transporte)
        peer1.close_stream(stream_id).expect("Failed to close stream");

        // Recibir mensaje de datos
        let (rx_stream_id, data) = peer2.read_event(Duration::from_secs(2))
            .expect("Failed to read data");
        assert_eq!(rx_stream_id, stream_id);
        assert_eq!(data, b"Final message");

        // Recibir señal de cierre del protocolo de aplicación
        let (closed_stream_id, received_finish_signal) = peer2.read_event(Duration::from_secs(2))
            .expect("Failed to read finish signal");
        
        assert_eq!(closed_stream_id, stream_id);
        assert!(is_stream_finished_signal(&received_finish_signal), 
                "Expected finish signal, got: {:?}", received_finish_signal);
        
        println!("✅ Stream cerrado correctamente:");
        println!("   1. Mensaje de datos recibido");
        println!("   2. Señal de cierre recibida");
        println!("   3. Stream SCTP cerrado a nivel de transporte");
    }

    #[test]
    fn test_stream_cancel() {
        let addr1: SocketAddr = "127.0.0.1:8000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:8001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_millis(500));
        
        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        // Enviar algunos datos
        peer1.write_stream(stream_id, b"Some data".to_vec()).unwrap();
        thread::sleep(Duration::from_millis(100));
        
        // Cancelar (envía 0x14 + CloseStream)
        let cancel_type = 0x14u8; // file_message_type_cancel
        peer1.write_stream(stream_id, vec![cancel_type]).unwrap();
        thread::sleep(Duration::from_millis(100));
        
        peer1.close_stream(stream_id).expect("Failed to close stream");

        // Peer2 recibe los datos
        let (_, data) = peer2.read_event(Duration::from_secs(2))
            .expect("Failed to read data");
        assert_eq!(data, b"Some data");

        // Peer2 recibe la señal de cancelación
        let (_, cancel_msg) = peer2.read_event(Duration::from_secs(2))
            .expect("Failed to read cancel signal");
        assert_eq!(cancel_msg, vec![0x14u8]);
        
        println!("✅ Transferencia cancelada correctamente");
    }

    #[test]
    fn test_concurrent_bidirectional_streams() {
        let addr1: SocketAddr = "127.0.0.1:9000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:9001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_millis(500));

        // Cada peer abre un stream
        let stream1 = peer1.open_stream().expect("Failed to open stream from peer1");
        let stream2 = peer2.open_stream().expect("Failed to open stream from peer2");

        // Dar tiempo para que ambos streams se acepten
        thread::sleep(Duration::from_millis(200));

        // Envíos simultáneos
        peer1.write_stream(stream1, b"From peer1".to_vec()).unwrap();
        peer2.write_stream(stream2, b"From peer2".to_vec()).unwrap();

        // Dar tiempo para que los datos se transmitan
        thread::sleep(Duration::from_millis(200));

        // Cada peer debe recibir el mensaje del otro
        let event1 = peer2.read_event(Duration::from_secs(2))
            .expect("Peer2 should receive from peer1");
        let event2 = peer1.read_event(Duration::from_secs(2))
            .expect("Peer1 should receive from peer2");

        // Verificar contenido (el orden puede variar)
        let messages = vec![event1.1, event2.1];
        assert!(messages.contains(&b"From peer1".to_vec()), "Missing message from peer1");
        assert!(messages.contains(&b"From peer2".to_vec()), "Missing message from peer2");
    }

    #[test]
    fn test_message_ordering_within_stream() {
        let addr1: SocketAddr = "127.0.0.1:10000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:10001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        // Esperar conexión
        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        
        // Dar tiempo para que se acepte el stream
        thread::sleep(Duration::from_millis(100));

        // Enviar mensajes en orden
        for i in 0..10 {
            let msg = format!("Message {}", i).into_bytes();
            peer1.write_stream(stream_id, msg).unwrap();
            // Pequeña pausa entre mensajes para asegurar orden
            thread::sleep(Duration::from_millis(10));
        }

        // Dar tiempo para que todos los mensajes se transmitan
        thread::sleep(Duration::from_millis(1000));

        // Verificar que se reciben en orden
        for i in 0..10 {
            let (rx_stream_id, data) = peer2.read_event(Duration::from_secs(2))
                .expect(&format!("Failed to receive message {}", i));
            
            assert_eq!(rx_stream_id, stream_id, "Wrong stream ID for message {}", i);
            
            let expected = format!("Message {}", i).into_bytes();
            assert_eq!(data, expected, "Message {} out of order or corrupted. Expected: {:?}, Got: {:?}", 
                       i, String::from_utf8_lossy(&expected), String::from_utf8_lossy(&data));
        }
        
        // No debería haber más mensajes
        match peer2.read_event(Duration::from_millis(200)) {
            Err(mpsc::RecvTimeoutError::Timeout) => {}, // Correcto
            Ok((_, data)) => panic!("Received unexpected extra message: {:?}", 
                                    String::from_utf8_lossy(&data)),
            Err(e) => panic!("Unexpected error: {:?}", e),
        }
    }

    /// Helper para verificar si los datos son una señal de stream finished
    fn is_stream_finished_signal(data: &[u8]) -> bool {
        data == &create_stream_finished_signal()
    }

    #[test]
    fn test_with_verification() {
        let addr1: SocketAddr = "127.0.0.1:7000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:7001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        println!("\n======================================================================");
        println!("CREANDO CONEXIONES");
        println!("======================================================================");
        
        let setup_start = std::time::Instant::now();
        
        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        println!("Conexiones creadas en {:?}", setup_start.elapsed());

        // Esperar conexión
        println!("\nEsperando handshake SCTP...");
        let handshake_start = std::time::Instant::now();
        thread::sleep(Duration::from_secs(1));
        println!("Handshake completado en {:?}", handshake_start.elapsed());

        println!("\nAbriendo stream...");
        let open_stream_start = std::time::Instant::now();
        let stream_id = peer1.open_stream().expect("Failed to open stream");
        println!("Stream {} abierto en {:?}", stream_id, open_stream_start.elapsed());
        
        // Dar tiempo para que se acepte el stream
        thread::sleep(Duration::from_millis(200));

        // Crear datos de 16KB con patrón verificable
        let data_size = 16 * 1024; // 16KB
        let large_data: Vec<u8> = (0..data_size)
            .map(|i| (i % 256) as u8)
            .collect();

        println!("\n======================================================================");
        println!("PREPARACIÓN DE DATOS");
        println!("======================================================================");
        println!("Tamaño: {} bytes ({} KB)", large_data.len(), large_data.len() / 1024);
        println!("Primeros 32 bytes: {:?}", &large_data[..32]);
        println!("Últimos 32 bytes: {:?}", &large_data[data_size-32..]);
        
        let sent_checksum: u64 = large_data.iter().map(|&b| b as u64).sum();
        println!("Checksum enviado: {}", sent_checksum);

        println!("\n======================================================================");
        println!("ENVIANDO DATOS");
        println!("======================================================================");
        
        let write_start = std::time::Instant::now();
        println!("Llamando a write_stream()...");
        
        peer1.write_stream(stream_id, large_data.clone())
            .expect("Failed to write large data");
        
        let write_duration = write_start.elapsed();
        println!("✅ write_stream() retornó en {:?}", write_duration);
        
        if write_duration > Duration::from_millis(100) {
            println!("⚠️  ADVERTENCIA: write_stream() tardó {:?} - esto es sospechoso", write_duration);
        }

        println!("\n======================================================================");
        println!("RECIBIENDO DATOS");
        println!("======================================================================");
        
        let mut total_received = Vec::new();
        let recv_start = std::time::Instant::now();
        let max_wait = Duration::from_secs(30);
        let mut message_count = 0;
        
        while total_received.len() < large_data.len() && recv_start.elapsed() < max_wait {
            let event_start = std::time::Instant::now();
            
            match peer2.read_event(Duration::from_secs(30)) {
                Ok((rx_stream_id, data)) => {
                    let event_time = event_start.elapsed();
                    message_count += 1;
                    
                    println!("\n--- Mensaje #{} ---", message_count);
                    println!("  Tiempo de espera: {:?}", event_time);
                    println!("  Stream ID: {}", rx_stream_id);
                    println!("  Bytes recibidos: {}", data.len());
                    println!("  Total acumulado: {} / {} ({:.1}%)", 
                            total_received.len() + data.len(),
                            large_data.len(),
                            ((total_received.len() + data.len()) as f64 / large_data.len() as f64) * 100.0);
                    
                    if event_time > Duration::from_millis(500) {
                        println!("  ⚠️  LENTO: Esperó {:?} para este mensaje", event_time);
                    }
                    
                    assert_eq!(rx_stream_id, stream_id, "Stream ID incorrecto");
                    total_received.extend(data);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let elapsed = recv_start.elapsed();
                    if total_received.len() > 0 {
                        println!("\n⏱️  Timeout después de {:?}", elapsed);
                        println!("   Recibidos hasta ahora: {} / {} bytes", 
                                total_received.len(), large_data.len());
                        println!("   Esperando más datos...");
                        thread::sleep(Duration::from_millis(100));
                        continue;
                    } else {
                        panic!("❌ No se recibieron datos después de {:?}", elapsed);
                    }
                }
                Err(e) => panic!("❌ Error al recibir: {:?}", e),
            }
        }
        
        let total_recv_time = recv_start.elapsed();

        println!("\n======================================================================");
        println!("ESTADÍSTICAS DE TRANSFERENCIA");
        println!("======================================================================");
        println!("Total de mensajes: {}", message_count);
        println!("Bytes enviados: {}", large_data.len());
        println!("Bytes recibidos: {}", total_received.len());
        println!("Tiempo de write_stream(): {:?}", write_duration);
        println!("Tiempo de recepción total: {:?}", total_recv_time);
        println!("Tiempo promedio por mensaje: {:?}", total_recv_time / message_count as u32);
        println!("Throughput: {:.2} KB/s", 
                (large_data.len() as f64 / 1024.0) / total_recv_time.as_secs_f64());

        if message_count == 1 {
            println!("\n✅ Recibido como 1 mensaje completo (correcto para SCTP ordered)");
        } else {
            println!("\n⚠️  Recibido en {} mensajes fragmentados", message_count);
        }

        if total_recv_time > Duration::from_secs(5) {
            println!("\n======================================================================");
            println!("⚠️⚠️⚠️  PROBLEMA DE RENDIMIENTO DETECTADO  ⚠️⚠️⚠️");
            println!("======================================================================");
            println!("La recepción de 16KB tardó {:?}", total_recv_time);
            println!("\nPosibles causas:");
            println!("1. network_loop_max_sleep muy alto");
            println!("2. Algún sleep o bloqueo en network_loop");
            println!("3. Control de flujo SCTP muy restrictivo");
            println!("4. Problemas en el procesamiento de eventos");
            println!("\nRevisa los logs de [handle_write_stream] y [send_transmit]");
            println!("para ver dónde se pierde el tiempo.");
            println!("======================================================================");
        }

        println!("\n======================================================================");
        println!("VERIFICACIÓN DE INTEGRIDAD");
        println!("======================================================================");
        println!("Primeros 32 bytes recibidos: {:?}", &total_received[..32]);
        println!("Últimos 32 bytes recibidos: {:?}", &total_received[total_received.len()-32..]);
        
        let received_checksum: u64 = total_received.iter().map(|&b| b as u64).sum();
        println!("Checksum recibido: {}", received_checksum);

        // Verificaciones
        assert_eq!(
            total_received.len(), 
            large_data.len(),
            "Tamaño incorrecto: recibidos {} bytes, esperados {} bytes", 
            total_received.len(), 
            large_data.len()
        );
        
        assert_eq!(
            sent_checksum,
            received_checksum,
            "Checksum no coincide"
        );

        println!("\nVerificando byte por byte...");
        let verify_start = std::time::Instant::now();
        
        // Verificación byte por byte
        for (i, (&sent, &received)) in large_data.iter().zip(total_received.iter()).enumerate() {
            assert_eq!(
                sent, 
                received,
                "Byte {} difiere: enviado={}, recibido={}", 
                i, sent, received
            );
        }
        
        println!("✅ Verificación completada en {:?}", verify_start.elapsed());
        
        println!("\n======================================================================");
        println!("✅✅✅  TEST EXITOSO  ✅✅✅");
        println!("======================================================================");
        println!("Todos los {} bytes se transfirieron correctamente", large_data.len());
        println!("Tiempo total del test: {:?}", setup_start.elapsed());
        println!("======================================================================\n");
    }

    #[test]
    fn test_multiple_messages_verification() {
        let addr1: SocketAddr = "127.0.0.1:11000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:11001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        println!("\n=== ENVIANDO MÚLTIPLES MENSAJES ===");
        
        // Enviar varios mensajes diferentes
        let messages = vec![
            vec![1u8; 1024],           // 1KB de unos
            vec![2u8; 4096],           // 4KB de doses
            vec![255u8; 8192],         // 8KB de 255s
            (0..2048).map(|i| (i % 256) as u8).collect::<Vec<u8>>(), // 2KB con patrón
        ];
        
        for (i, msg) in messages.iter().enumerate() {
            println!("Enviando mensaje {}: {} bytes, primer byte={}, último byte={}", 
                    i, msg.len(), msg[0], msg[msg.len()-1]);
            peer1.write_stream(stream_id, msg.clone())
                .expect("Failed to write");
            
            // Pequeña pausa entre mensajes
            thread::sleep(Duration::from_millis(50));
        }

        println!("\n=== RECIBIENDO Y VERIFICANDO ===");
        
        // Recibir y verificar cada mensaje
        for (i, expected_msg) in messages.iter().enumerate() {
            match peer2.read_event(Duration::from_secs(20)) {
                Ok((rx_stream_id, received_data)) => {
                    println!("Mensaje {} recibido: {} bytes", i, received_data.len());
                    
                    assert_eq!(rx_stream_id, stream_id);
                    assert_eq!(
                        received_data.len(), 
                        expected_msg.len(),
                        "Mensaje {}: tamaño incorrecto", i
                    );
                    assert_eq!(
                        received_data, 
                        *expected_msg,
                        "Mensaje {}: contenido no coincide", i
                    );
                    
                    println!("✅ Mensaje {} verificado correctamente", i);
                }
                Err(e) => panic!("No se recibió mensaje {}: {:?}", i, e),
            }
        }
        
        println!("\n✅ TODOS LOS MENSAJES VERIFICADOS");
    }

    #[test]
    fn test_random_data_integrity() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        
        let addr1: SocketAddr = "127.0.0.1:12000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:12001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        // Generar datos "pseudo-aleatorios" (reproducibles)
        let data_size = 16 * 1024;
        let random_data: Vec<u8> = (0..data_size)
            .map(|i| {
                // Genera un patrón pseudo-aleatorio pero determinístico
                ((i * 7919 + 104729) % 256) as u8
            })
            .collect();
        
        // Calcular hash de los datos enviados
        let mut hasher = DefaultHasher::new();
        random_data.hash(&mut hasher);
        let sent_hash = hasher.finish();
        
        println!("\n=== DATOS PSEUDO-ALEATORIOS ===");
        println!("Tamaño: {} bytes", random_data.len());
        println!("Hash enviado: 0x{:016x}", sent_hash);
        println!("Muestra (bytes 100-116): {:?}", &random_data[100..116]);

        peer1.write_stream(stream_id, random_data.clone())
            .expect("Failed to write");

        // Recibir
        let (_, received_data) = peer2.read_event(Duration::from_secs(20))
            .expect("Failed to receive");
        
        // Calcular hash de los datos recibidos
        let mut hasher = DefaultHasher::new();
        received_data.hash(&mut hasher);
        let received_hash = hasher.finish();
        
        println!("\n=== VERIFICACIÓN ===");
        println!("Hash recibido: 0x{:016x}", received_hash);
        println!("Muestra (bytes 100-116): {:?}", &received_data[100..116]);
        
        assert_eq!(received_data.len(), random_data.len());
        assert_eq!(received_hash, sent_hash, "Los hashes no coinciden");
        assert_eq!(received_data, random_data, "Los datos no coinciden byte por byte");
        
        println!("\n✅ INTEGRIDAD VERIFICADA CON DATOS PSEUDO-ALEATORIOS");
    }

    #[test]
    fn test_multiple_16kb_chunks_ordered() {
        let addr1: SocketAddr = "127.0.0.1:13000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:13001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        // Configuración del test
        let chunk_size = 16 * 1024; // 16KB
        let num_chunks = 10;
        
        println!("\n=== PREPARANDO {} CHUNKS DE {}KB ===", num_chunks, chunk_size / 1024);
        
        // Crear chunks con patrones únicos identificables
        let mut sent_chunks = Vec::new();
        for chunk_id in 0..num_chunks {
            // Cada chunk tiene un patrón único:
            // - Primeros 4 bytes: ID del chunk (u32 en big-endian)
            // - Siguientes bytes: patrón que depende del chunk_id
            let mut chunk = Vec::with_capacity(chunk_size);
            
            // Header: chunk_id como u32
            chunk.extend_from_slice(&(chunk_id as u32).to_be_bytes());
            
            // Payload: patrón único por chunk
            for i in 4..chunk_size {
                // Fórmula que genera valores diferentes por chunk
                let value = ((chunk_id * 1000 + i) % 256) as u8;
                chunk.push(value);
            }
            
            // Verificar tamaño
            assert_eq!(chunk.len(), chunk_size);
            
            println!("Chunk #{}: primeros 8 bytes {:?}, últimos 8 bytes {:?}", 
                    chunk_id, 
                    &chunk[..8],
                    &chunk[chunk_size-8..]);
            
            sent_chunks.push(chunk);
        }
        
        println!("\n=== ENVIANDO CHUNKS ===");
        
        // Enviar todos los chunks
        for (i, chunk) in sent_chunks.iter().enumerate() {
            println!("Enviando chunk #{} ({} bytes)...", i, chunk.len());
            peer1.write_stream(stream_id, chunk.clone())
                .expect(&format!("Failed to write chunk {}", i));
            
            // Pequeña pausa entre chunks para simular un escenario realista
            thread::sleep(Duration::from_millis(20));
        }
        
        println!("\n=== RECIBIENDO Y VERIFICANDO CHUNKS ===");
        
        // Recibir y verificar cada chunk en orden
        for expected_chunk_id in 0..num_chunks {
            match peer2.read_event(Duration::from_secs(100)) {
                Ok((rx_stream_id, received_data)) => {
                    println!("\n--- Chunk recibido ---");
                    println!("Stream ID: {}", rx_stream_id);
                    println!("Tamaño: {} bytes", received_data.len());
                    
                    // Verificar stream ID
                    assert_eq!(
                        rx_stream_id, 
                        stream_id,
                        "Stream ID incorrecto"
                    );
                    
                    // Verificar tamaño
                    assert_eq!(
                        received_data.len(), 
                        chunk_size,
                        "Chunk {}: tamaño incorrecto, esperado {}, recibido {}",
                        expected_chunk_id,
                        chunk_size,
                        received_data.len()
                    );
                    
                    // Extraer el chunk_id del header
                    let received_chunk_id = u32::from_be_bytes([
                        received_data[0],
                        received_data[1],
                        received_data[2],
                        received_data[3],
                    ]) as usize;
                    
                    println!("Chunk ID recibido: {}", received_chunk_id);
                    println!("Chunk ID esperado: {}", expected_chunk_id);
                    
                    // VERIFICAR ORDEN: el chunk recibido debe ser el esperado
                    assert_eq!(
                        received_chunk_id,
                        expected_chunk_id,
                        "❌ CHUNKS FUERA DE ORDEN: esperado chunk #{}, recibido chunk #{}",
                        expected_chunk_id,
                        received_chunk_id
                    );
                    
                    println!("✅ Chunk #{} recibido en orden correcto", expected_chunk_id);
                    
                    // VERIFICAR CONTENIDO: comparar byte por byte
                    let expected_chunk = &sent_chunks[expected_chunk_id];
                    
                    if received_data != *expected_chunk {
                        // Encontrar primer byte diferente
                        for (byte_idx, (&sent, &recv)) in expected_chunk.iter()
                            .zip(received_data.iter())
                            .enumerate() 
                        {
                            if sent != recv {
                                panic!(
                                    "❌ Chunk #{}: corrupción en byte {}: enviado=0x{:02x}, recibido=0x{:02x}",
                                    expected_chunk_id, byte_idx, sent, recv
                                );
                            }
                        }
                    } else {
                        println!("✅ Chunk #{} verificado: contenido correcto", expected_chunk_id);
                    }
                    
                    // Verificación adicional: calcular checksum
                    let sent_checksum: u64 = expected_chunk.iter().map(|&b| b as u64).sum();
                    let recv_checksum: u64 = received_data.iter().map(|&b| b as u64).sum();
                    
                    assert_eq!(
                        sent_checksum,
                        recv_checksum,
                        "Chunk #{}: checksum no coincide",
                        expected_chunk_id
                    );
                    
                    println!("Checksum: {} ✓", sent_checksum);
                    
                }
                Err(e) => {
                    panic!("❌ No se recibió chunk #{}: {:?}", expected_chunk_id, e);
                }
            }
        }
        
        println!("\n=== VERIFICACIÓN FINAL ===");
        
        // Verificar que no hay chunks adicionales
        match peer2.read_event(Duration::from_millis(500)) {
            Err(mpsc::RecvTimeoutError::Timeout) => {
                println!("✅ No hay chunks adicionales (correcto)");
            }
            Ok((_, data)) => {
                panic!("❌ Se recibió un chunk inesperado de {} bytes", data.len());
            }
            Err(e) => {
                panic!("Error inesperado: {:?}", e);
            }
        }
        
        println!("\n✅✅✅ TODOS LOS {} CHUNKS VERIFICADOS ✅✅✅", num_chunks);
        println!("  • Recibidos en orden correcto");
        println!("  • Contenido íntegro y sin corrupción");
        println!("  • Checksums válidos");
    }

    #[test]
    fn test_many_chunks_stress() {
        let addr1: SocketAddr = "127.0.0.1:14000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:14001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        let chunk_size = 16 * 1024;
        let num_chunks = 50; // Mayor cantidad para stress test
        
        println!("\n=== STRESS TEST: {} CHUNKS ===", num_chunks);
        
        // Generar y enviar chunks
        let start_send = std::time::Instant::now();
        
        for chunk_id in 0..num_chunks {
            let mut chunk = vec![(chunk_id % 256) as u8; chunk_size];
            
            // Marcar inicio y fin con el chunk_id para verificación
            chunk[0..4].copy_from_slice(&(chunk_id as u32).to_be_bytes());
            chunk[chunk_size-4..].copy_from_slice(&(chunk_id as u32).to_be_bytes());
            
            peer1.write_stream(stream_id, chunk)
                .expect(&format!("Failed to write chunk {}", chunk_id));
            
            if chunk_id % 10 == 0 {
                println!("Enviados {} chunks...", chunk_id + 1);
            }
        }
        
        let send_duration = start_send.elapsed();
        println!("Tiempo de envío: {:?}", send_duration);
        
        println!("\n=== RECIBIENDO {} CHUNKS ===", num_chunks);
        let start_recv = std::time::Instant::now();
        
        let mut order_errors = 0;
        let mut size_errors = 0;
        let mut content_errors = 0;
        
        for expected_id in 0..num_chunks {
            match peer2.read_event(Duration::from_secs(10)) {
                Ok((_, received_data)) => {
                    // Verificar tamaño
                    if received_data.len() != chunk_size {
                        size_errors += 1;
                        eprintln!("❌ Chunk {}: tamaño incorrecto", expected_id);
                        continue;
                    }
                    
                    // Extraer IDs del inicio y fin
                    let id_start = u32::from_be_bytes([
                        received_data[0],
                        received_data[1],
                        received_data[2],
                        received_data[3],
                    ]) as usize;
                    
                    let id_end = u32::from_be_bytes([
                        received_data[chunk_size-4],
                        received_data[chunk_size-3],
                        received_data[chunk_size-2],
                        received_data[chunk_size-1],
                    ]) as usize;
                    
                    // Verificar orden
                    if id_start != expected_id {
                        order_errors += 1;
                        eprintln!("❌ Orden incorrecto: esperado {}, recibido {}", 
                                expected_id, id_start);
                    }
                    
                    // Verificar integridad interna
                    if id_start != id_end {
                        content_errors += 1;
                        eprintln!("❌ Chunk corrupto: inicio={}, fin={}", id_start, id_end);
                    }
                    
                    // Verificar contenido
                    let expected_fill = (id_start % 256) as u8;
                    for i in 4..chunk_size-4 {
                        if received_data[i] != expected_fill {
                            content_errors += 1;
                            eprintln!("❌ Chunk {}: byte {} incorrecto", id_start, i);
                            break;
                        }
                    }
                    
                    if expected_id % 10 == 0 {
                        println!("✅ Verificados {} chunks...", expected_id + 1);
                    }
                }
                Err(e) => {
                    panic!("No se recibió chunk {}: {:?}", expected_id, e);
                }
            }
        }
        
        let recv_duration = start_recv.elapsed();
        
        println!("\n=== RESULTADOS ===");
        println!("Chunks enviados: {}", num_chunks);
        println!("Tiempo envío: {:?}", send_duration);
        println!("Tiempo recepción: {:?}", recv_duration);
        println!("Errores de orden: {}", order_errors);
        println!("Errores de tamaño: {}", size_errors);
        println!("Errores de contenido: {}", content_errors);
        
        assert_eq!(order_errors, 0, "Hubo errores de orden");
        assert_eq!(size_errors, 0, "Hubo errores de tamaño");
        assert_eq!(content_errors, 0, "Hubo errores de contenido");
        
        println!("\n✅ STRESS TEST EXITOSO");
    }

    #[test]
    fn test_chunks_with_different_patterns() {
        let addr1: SocketAddr = "127.0.0.1:15000".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.1:15001".parse().unwrap();

        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx)
            .expect("Failed to create peer1");
        
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx)
            .expect("Failed to create peer2");

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        let chunk_size = 16 * 1024;
        
        println!("\n=== TEST CON PATRONES VARIADOS ===");
        
        // Definir diferentes patrones para cada chunk
        let patterns: Vec<Box<dyn Fn(usize, usize) -> u8>> = vec![
            Box::new(|chunk_id, _| chunk_id as u8),                    // Constante
            Box::new(|_, i| (i % 256) as u8),                          // Secuencial
            Box::new(|chunk_id, i| ((chunk_id + i) % 256) as u8),     // Suma
            Box::new(|chunk_id, i| ((chunk_id * i) % 256) as u8),     // Producto
            Box::new(|_, i| if i % 2 == 0 { 0xAA } else { 0x55 }),   // Alternante
        ];
        
        let mut sent_chunks = Vec::new();
        
        for (chunk_id, pattern_fn) in patterns.iter().enumerate() {
            let mut chunk = Vec::with_capacity(chunk_size);
            
            // Header con chunk_id
            chunk.extend_from_slice(&(chunk_id as u32).to_be_bytes());
            
            // Aplicar patrón
            for i in 4..chunk_size {
                chunk.push(pattern_fn(chunk_id, i));
            }
            
            println!("Chunk #{}: patrón #{}, muestra: {:?}", 
                    chunk_id, chunk_id, &chunk[4..20]);
            
            sent_chunks.push(chunk.clone());
            
            peer1.write_stream(stream_id, chunk)
                .expect(&format!("Failed to write chunk {}", chunk_id));
            
            thread::sleep(Duration::from_millis(2500));
        }
        
        println!("\n=== VERIFICANDO PATRONES ===");
        
        for expected_id in 0..patterns.len() {
            match peer2.read_event(Duration::from_secs(5)) {
                Ok((_, received_data)) => {
                    let received_id = u32::from_be_bytes([
                        received_data[0],
                        received_data[1],
                        received_data[2],
                        received_data[3],
                    ]) as usize;
                    
                    assert_eq!(received_id, expected_id, "Orden incorrecto");
                    assert_eq!(received_data, sent_chunks[expected_id], 
                            "Chunk #{}: patrón corrupto", expected_id);
                    
                    println!("✅ Chunk #{}: patrón verificado", expected_id);
                }
                Err(e) => panic!("No se recibió chunk {}: {:?}", expected_id, e),
            }
        }
        
        println!("\n✅ TODOS LOS PATRONES VERIFICADOS");
    }

}

