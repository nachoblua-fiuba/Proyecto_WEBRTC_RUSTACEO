#[cfg(test)]
mod integration_tests {
    use roomrtc::config::utils::load_u8_or_default;
    use roomrtc::media_capture_n_encoding::utils::BorrowedBuffer;
    use roomrtc::sctp::utils_network::create_stream_finished_signal;
    use roomrtc::sctp::{
        FileHandler, FileTransferMessage, NetworkCommand, network::network_loop,
        streams::NetworkAddrs,
    };
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::sync::mpsc;
    use std::sync::mpsc::{Receiver, Sender, SyncSender};
    use std::thread;
    use std::time::Duration;

    static NEXT_PORT: AtomicU16 = AtomicU16::new(10000);

    fn vec_to_borrowed_buffer(data: Vec<u8>) -> BorrowedBuffer {
        let (return_tx, _return_rx) = mpsc::channel();
        let len = data.len();
        let mut buf = BorrowedBuffer::new(data, return_tx);
        buf.set_len(len);
        buf
    }
    /// Simula un socket UDP usando canales con BorrowedBuffer
    struct MockUdpPair;

    impl MockUdpPair {
        fn new() -> Self {
            Self
        }

        fn split(
            self,
        ) -> (
            (Sender<Vec<u8>>, Receiver<BorrowedBuffer>),
            (Sender<Vec<u8>>, Receiver<BorrowedBuffer>),
        ) {
            let (p1_to_p2_tx, p1_to_p2_rx) = mpsc::channel::<Vec<u8>>();
            let (p2_to_p1_tx, p2_to_p1_rx) = mpsc::channel::<Vec<u8>>();
            let (p1_in_tx, p1_in_rx) = mpsc::channel::<BorrowedBuffer>();
            let (p2_in_tx, p2_in_rx) = mpsc::channel::<BorrowedBuffer>();

            thread::spawn(move || {
                while let Ok(data) = p2_to_p1_rx.recv() {
                    if p1_in_tx.send(vec_to_borrowed_buffer(data)).is_err() {
                        break;
                    }
                }
            });

            thread::spawn(move || {
                while let Ok(data) = p1_to_p2_rx.recv() {
                    if p2_in_tx.send(vec_to_borrowed_buffer(data)).is_err() {
                        break;
                    }
                }
            });

            ((p1_to_p2_tx, p1_in_rx), (p2_to_p1_tx, p2_in_rx))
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

        fn write_stream(
            &self,
            stream_id: u16,
            data: Vec<u8>,
        ) -> Result<(), mpsc::SendError<NetworkCommand>> {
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
            let deadline = std::time::Instant::now() + timeout;

            while events.len() < count {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match self.network_rx.recv_timeout(remaining) {
                    Ok(event) => events.push(event),
                    Err(_) => break,
                }
            }
            events
        }
    }

    fn alloc_addr_pair() -> (SocketAddr, SocketAddr) {
        let base = NEXT_PORT.fetch_add(2, Ordering::SeqCst);
        (
            format!("127.0.0.1:{}", base).parse().unwrap(),
            format!("127.0.0.1:{}", base + 1).parse().unwrap(),
        )
    }

    fn build_chunk_packet(seq: u64, payload: &[u8]) -> Vec<u8> {
        let msg_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let mut pkt = vec![msg_type];
        pkt.extend_from_slice(&seq.to_be_bytes());
        pkt.extend_from_slice(payload);
        pkt
    }

    fn create_test_connection(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<BorrowedBuffer>,
        udp_tx: Sender<Vec<u8>>,
    ) -> Result<TestPeer, Box<dyn std::error::Error>> {
        let max_in_flight = 8;
        let max_writer_chunks = 8;

        let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(max_in_flight);
        let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(max_writer_chunks);
        let (writer_to_reader_tx, writer_to_reader_rx) = mpsc::channel::<FileTransferMessage>();

        let udp_channels = (udp_rx, udp_tx);
        let addrs = NetworkAddrs {
            local_ip: Some(local_addr.ip()),
            remote_addr,
            local_addr,
        };

        std::thread::spawn(move || {
            network_loop(
                udp_channels,
                cmd_rx,
                evt_tx,
                0, // initial_stream_id: network_loop lo calcula internamente según addrs
                addrs,
            );
        });

        let handler = FileHandler::new(cmd_tx, evt_rx, writer_to_reader_tx, writer_to_reader_rx);
        Ok(TestPeer::from_handler(handler))
    }

    #[test]
    fn test_open_multiple_streams() {
        let (addr1, addr2) = alloc_addr_pair();
        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx).unwrap();
        let _peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx).unwrap();

        thread::sleep(Duration::from_millis(500));

        let stream1 = peer1.open_stream().expect("Failed to open stream 1");
        let stream2 = peer1.open_stream().expect("Failed to open stream 2");
        let stream3 = peer1.open_stream().expect("Failed to open stream 3");

        // Los IDs deben ser únicos
        assert_ne!(stream1, stream2);
        assert_ne!(stream2, stream3);
        assert_ne!(stream1, stream3);

        // peer1 tiene addr1 < addr2, así que usa IDs pares: 0, 2, 4
        assert_eq!(stream1 % 2, 0, "peer1 debería usar stream IDs pares");
        assert_eq!(stream2 % 2, 0);
        assert_eq!(stream3 % 2, 0);

        // Deben ser consecutivos
        assert_eq!(stream2, stream1 + 2);
        assert_eq!(stream3, stream2 + 2);
    }

    #[test]
    fn test_chunk_transfer() {
        let (addr1, addr2) = alloc_addr_pair();
        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx).unwrap();
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx).unwrap();

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        let chunks: Vec<(&str, Vec<u8>)> = vec![
            ("chunk 0", build_chunk_packet(0, b"hello")),
            ("chunk 1", build_chunk_packet(1, b"world")),
            ("chunk 2", build_chunk_packet(2, b"!")),
        ];

        for (label, pkt) in &chunks {
            peer1
                .write_stream(stream_id, pkt.clone())
                .unwrap_or_else(|e| panic!("Failed to send {}: {}", label, e));
        }

        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let all_events = peer2.collect_events(10, Duration::from_secs(3));

        let mut chunks_received: Vec<Vec<u8>> = Vec::new();
        for (_, data) in &all_events {
            let mut i = 0;
            while i < data.len() {
                if data[i] != chunk_type {
                    break;
                }
                let start = i;
                i += 9;
                while i < data.len() && data[i] != chunk_type {
                    i += 1;
                }
                chunks_received.push(data[start..i].to_vec());
            }
        }

        assert_eq!(
            chunks_received.len(),
            3,
            "peer2 debería recibir 3 chunks, recibió {}",
            chunks_received.len()
        );

        let expected_payloads = [b"hello".as_ref(), b"world".as_ref(), b"!".as_ref()];

        for (i, chunk_data) in chunks_received.iter().enumerate() {
            let seq = u64::from_be_bytes(chunk_data[1..9].try_into().unwrap());
            assert_eq!(seq, i as u64, "chunk {} tiene seq incorrecto: {}", i, seq);
            assert_eq!(
                &chunk_data[9..],
                expected_payloads[i],
                "payload del chunk {} no coincide",
                i
            );
        }

        println!(
            "✅ {} chunks transferidos correctamente",
            chunks_received.len()
        );
    }

    #[test]
    fn test_chunk_transfer_volume() {
        let (addr1, addr2) = alloc_addr_pair();
        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx).unwrap();
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx).unwrap();

        thread::sleep(Duration::from_millis(500));

        let stream_id = peer1.open_stream().expect("Failed to open stream");
        thread::sleep(Duration::from_millis(100));

        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let num_chunks: u64 = 100;
        let payload_size = 16 * 1024;

        let expected_payload: Vec<u8> = (0..payload_size).map(|i| (i % 256) as u8).collect();

        for seq in 0..num_chunks {
            let pkt = build_chunk_packet(seq, &expected_payload);
            peer1
                .write_stream(stream_id, pkt)
                .unwrap_or_else(|e| panic!("Failed to send chunk {}: {}", seq, e));
        }

        // Recolectar eventos filtrando solo chunks, hasta tener 100 o agotar timeout
        let mut chunks_received: Vec<Vec<u8>> = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);

        while chunks_received.len() < num_chunks as usize {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let events = peer2.collect_events(10, remaining.min(Duration::from_millis(500)));
            if events.is_empty() {
                break;
            }
            for (_, data) in events {
                if !data.is_empty() && data[0] == chunk_type {
                    chunks_received.push(data);
                }
            }
        }

        println!("chunks recibidos: {}/{}", chunks_received.len(), num_chunks);

        assert_eq!(
            chunks_received.len(),
            num_chunks as usize,
            "se esperaban {} chunks, llegaron {}",
            num_chunks,
            chunks_received.len()
        );

        for (i, chunk_data) in chunks_received.iter().enumerate() {
            let seq = u64::from_be_bytes(chunk_data[1..9].try_into().unwrap());
            assert_eq!(seq, i as u64, "chunk {} tiene seq incorrecto: {}", i, seq);
            assert_eq!(
                &chunk_data[9..],
                expected_payload.as_slice(),
                "payload del chunk {} no coincide",
                i
            );
        }

        println!(
            "✅ {} chunks de {}KB transferidos correctamente ({} MB total)",
            num_chunks,
            payload_size / 1024,
            (num_chunks as usize * payload_size) / (1024 * 1024)
        );
    }

    #[test]
    fn test_simultaneous_transfers() {
        let (addr1, addr2) = alloc_addr_pair();
        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx).unwrap();
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx).unwrap();

        thread::sleep(Duration::from_millis(500));

        let stream_a = peer1.open_stream().expect("Failed to open stream A");
        let stream_b = peer1.open_stream().expect("Failed to open stream B");
        thread::sleep(Duration::from_millis(100));

        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let num_chunks: u64 = 20;
        let payload_a: Vec<u8> = vec![0xAA; 1024];
        let payload_b: Vec<u8> = vec![0xBB; 1024];

        // Enviar chunks intercalados en ambos streams
        for seq in 0..num_chunks {
            peer1
                .write_stream(stream_a, build_chunk_packet(seq, &payload_a))
                .unwrap_or_else(|e| panic!("Failed to send chunk {} on stream_a: {}", seq, e));
            peer1
                .write_stream(stream_b, build_chunk_packet(seq, &payload_b))
                .unwrap_or_else(|e| panic!("Failed to send chunk {} on stream_b: {}", seq, e));
        }

        // Recolectar todos los eventos separando por stream
        let mut chunks_a: Vec<Vec<u8>> = Vec::new();
        let mut chunks_b: Vec<Vec<u8>> = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);

        while (chunks_a.len() + chunks_b.len()) < (num_chunks * 2) as usize {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }

            let events = peer2.collect_events(10, remaining.min(Duration::from_millis(500)));
            if events.is_empty() {
                break;
            }

            for (rx_stream, data) in events {
                if data.is_empty() || data[0] != chunk_type {
                    continue;
                }
                if rx_stream == stream_a {
                    chunks_a.push(data);
                } else if rx_stream == stream_b {
                    chunks_b.push(data);
                }
            }
        }

        println!("stream_a chunks: {}/{}", chunks_a.len(), num_chunks);
        println!("stream_b chunks: {}/{}", chunks_b.len(), num_chunks);

        assert_eq!(
            chunks_a.len(),
            num_chunks as usize,
            "stream_a esperaba {} chunks, llegaron {}",
            num_chunks,
            chunks_a.len()
        );
        assert_eq!(
            chunks_b.len(),
            num_chunks as usize,
            "stream_b esperaba {} chunks, llegaron {}",
            num_chunks,
            chunks_b.len()
        );

        // Verificar que los chunks de cada stream tienen el payload correcto (no se mezclaron)
        for (i, data) in chunks_a.iter().enumerate() {
            assert_eq!(
                &data[9..],
                payload_a.as_slice(),
                "stream_a chunk {} tiene payload incorrecto (posible mezcla con stream_b)",
                i
            );
        }
        for (i, data) in chunks_b.iter().enumerate() {
            assert_eq!(
                &data[9..],
                payload_b.as_slice(),
                "stream_b chunk {} tiene payload incorrecto (posible mezcla con stream_a)",
                i
            );
        }

        println!(
            "✅ {} chunks por stream transferidos sin mezcla",
            num_chunks
        );
    }

    #[test]
    fn test_bidirectional_chunks() {
        let (addr1, addr2) = alloc_addr_pair();
        let mock_udp = MockUdpPair::new();
        let ((peer1_tx, peer1_rx), (peer2_tx, peer2_rx)) = mock_udp.split();

        let peer1 = create_test_connection(addr1, addr2, peer1_rx, peer1_tx).unwrap();
        let peer2 = create_test_connection(addr2, addr1, peer2_rx, peer2_tx).unwrap();

        thread::sleep(Duration::from_millis(500));

        let stream_1to2 = peer1
            .open_stream()
            .expect("Failed to open stream peer1->peer2");
        let stream_2to1 = peer2
            .open_stream()
            .expect("Failed to open stream peer2->peer1");
        thread::sleep(Duration::from_millis(100));

        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let num_chunks: u64 = 20;
        let payload_1to2: Vec<u8> = vec![0xAA; 1024];
        let payload_2to1: Vec<u8> = vec![0xBB; 1024];

        // Enviar en ambas direcciones desde threads separados
        let peer1_tx_clone = peer1.network_tx.clone();
        let peer2_tx_clone = peer2.network_tx.clone();
        let p1to2 = payload_1to2.clone();
        let p2to1 = payload_2to1.clone();

        let handle_send1 = thread::spawn(move || {
            for seq in 0..num_chunks {
                peer1_tx_clone
                    .send(NetworkCommand::WriteStream {
                        stream_id: stream_1to2,
                        data: build_chunk_packet(seq, &p1to2),
                    })
                    .unwrap();
            }
        });

        let handle_send2 = thread::spawn(move || {
            for seq in 0..num_chunks {
                peer2_tx_clone
                    .send(NetworkCommand::WriteStream {
                        stream_id: stream_2to1,
                        data: build_chunk_packet(seq, &p2to1),
                    })
                    .unwrap();
            }
        });

        // Recolectar en paralelo mientras se envía
        let num_chunks_usize = num_chunks as usize;

        let handle_recv2 = {
            let network_rx = peer2.network_rx;
            thread::spawn(move || {
                let mut received = Vec::new();
                let deadline = std::time::Instant::now() + Duration::from_secs(15);
                while received.len() < num_chunks_usize {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    match network_rx.recv_timeout(remaining.min(Duration::from_millis(500))) {
                        Ok((_, data)) if !data.is_empty() && data[0] == chunk_type => {
                            received.push(data);
                        }
                        Err(_) => break,
                        _ => {}
                    }
                }
                received
            })
        };

        let handle_recv1 = {
            let network_rx = peer1.network_rx;
            thread::spawn(move || {
                let mut received = Vec::new();
                let deadline = std::time::Instant::now() + Duration::from_secs(15);
                while received.len() < num_chunks_usize {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    match network_rx.recv_timeout(remaining.min(Duration::from_millis(500))) {
                        Ok((_, data)) if !data.is_empty() && data[0] == chunk_type => {
                            received.push(data);
                        }
                        Err(_) => break,
                        _ => {}
                    }
                }
                received
            })
        };

        handle_send1.join().unwrap();
        handle_send2.join().unwrap();
        let received_by_peer2 = handle_recv2.join().unwrap();
        let received_by_peer1 = handle_recv1.join().unwrap();

        println!("peer2 recibió: {}/{}", received_by_peer2.len(), num_chunks);
        println!("peer1 recibió: {}/{}", received_by_peer1.len(), num_chunks);

        assert_eq!(
            received_by_peer2.len(),
            num_chunks_usize,
            "peer2 esperaba {} chunks, llegaron {}",
            num_chunks,
            received_by_peer2.len()
        );
        assert_eq!(
            received_by_peer1.len(),
            num_chunks_usize,
            "peer1 esperaba {} chunks, llegaron {}",
            num_chunks,
            received_by_peer1.len()
        );

        for (i, data) in received_by_peer2.iter().enumerate() {
            assert_eq!(
                &data[9..],
                payload_1to2.as_slice(),
                "peer2 chunk {} tiene payload incorrecto",
                i
            );
        }
        for (i, data) in received_by_peer1.iter().enumerate() {
            assert_eq!(
                &data[9..],
                payload_2to1.as_slice(),
                "peer1 chunk {} tiene payload incorrecto",
                i
            );
        }

        println!("✅ transferencia bidireccional simultánea correcta");
    }
}
