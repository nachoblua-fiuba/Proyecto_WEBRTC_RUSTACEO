#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex, RwLock};
    use std::thread;
    use std::time::Duration;

    use opus::Encoder as OpusEncoder;
    use opus::{Application, Channels, Encoder};
    use roomrtc::config::utils::load_u8_or_default;
    use roomrtc::media_capture_and_processing::frameassembly::{
        FrameAssemblerConfig, RtpFrameAssembler,
    };
    use roomrtc::media_capture_and_processing::utils::BorrowedBuffer;
    use roomrtc::media_capture_and_processing::{
        audio_manager::{AudioManager, AudioPlayback},
        frame_decoding::DecodeFrame,
        frame_encoding::{EncodeFrame, EncodedFrame, EncodingError},
        framergb8::FrameRgb8,
        mediaerror::MediaError,
    };
    use roomrtc::rtp_tools::h264rtp_packetizer::H264RtpPacketizer;
    use roomrtc::rtp_tools::opus_rtp_packetizer::OpusRtpPacketizer;
    use roomrtc::rtp_tools::rtcp::{Rtcp, SenderInfo};
    use roomrtc::rtp_tools::srtcp::SrtcpContext;
    use roomrtc::rtp_tools::srtp::{SrtpContext, SrtpError};
    use roomrtc::sctp::{
        FileHandler, FileTransferMessage, NetworkCommand, network::network_loop,
        streams::NetworkAddrs,
    };
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::sync::mpsc::{Receiver, Sender, SyncSender};

    static NEXT_PORT: AtomicU16 = AtomicU16::new(20000);

    // claves de prueba (simulan salida de DTLS)
    // En producción estas vienen del handshake DTLS-SRTP.
    const TEST_MASTER_KEY: [u8; 16] = [0xAB; 16];
    const TEST_MASTER_SALT: [u8; 14] = [0xCD; 14];
    const TEST_SSRC: u32 = 0x12345678;

    /// Genera un frame RGB8 con ruido aleatorio
    fn crear_noisy_frame(width: usize, height: usize, seed: u8) -> FrameRgb8 {
        let mut data = Vec::with_capacity(width * height * 3);
        for i in 0..(width * height) {
            data.push((i as u8).wrapping_add(seed).wrapping_mul(3));
            data.push((i as u8).wrapping_add(seed).wrapping_mul(5));
            data.push((i as u8).wrapping_add(seed).wrapping_mul(7));
        }
        FrameRgb8::new(data, width, height).unwrap()
    }

    /// construye un paquete RTP mínimo con header y payload dado.
    fn crear_rtp_packet(seq: u16, ts: u32, ssrc: u32, payload: &[u8]) -> Vec<u8> {
        let mut pkt = vec![
            0x80,
            0x60,
            (seq >> 8) as u8,
            seq as u8,
            (ts >> 24) as u8,
            (ts >> 16) as u8,
            (ts >> 8) as u8,
            ts as u8,
            (ssrc >> 24) as u8,
            (ssrc >> 16) as u8,
            (ssrc >> 8) as u8,
            ssrc as u8,
        ];
        pkt.extend_from_slice(payload);
        pkt
    }

    /// construye un paquete de chunk SCTP con tipo, sequence number de 8 bytes y payload.
    fn build_chunk_packet(seq: u64, payload: &[u8]) -> Vec<u8> {
        let msg_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let mut pkt = vec![msg_type];
        pkt.extend_from_slice(&seq.to_be_bytes());
        pkt.extend_from_slice(payload);
        pkt
    }

    fn vec_to_borrowed_buffer(data: Vec<u8>) -> BorrowedBuffer {
        let (return_tx, _return_rx) = mpsc::channel();
        let len = data.len();
        let mut buf = BorrowedBuffer::new(data, return_tx);
        buf.set_len(len);
        buf
    }

    /// asigna un par de puertos locales únicos usando un AtomicU16 para evitar conflictos entre tests que corren en paralelo.
    fn alloc_addr_pair() -> (SocketAddr, SocketAddr) {
        let base = NEXT_PORT.fetch_add(2, Ordering::SeqCst);
        (
            format!("127.0.0.1:{}", base).parse().unwrap(),
            format!("127.0.0.1:{}", base + 1).parse().unwrap(),
        )
    }

    /// Simula un par de sockets UDP con canales mpsc.
    type ChannelPair<T, U> = (Sender<T>, Receiver<U>);
    struct MockUdpPair;

    impl MockUdpPair {
        fn new() -> Self {
            Self
        }

        fn split(
            self,
        ) -> (
            ChannelPair<Vec<u8>, BorrowedBuffer>,
            ChannelPair<Vec<u8>, BorrowedBuffer>,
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

    /// Wrapper que expone la API de un peer SCTP: canal de comandos hacia network_loop y canal de eventos (stream_id, datos) desde el peer remoto.
    struct SctpPeer {
        pub network_tx: SyncSender<NetworkCommand>,
        pub network_rx: Receiver<(u16, Vec<u8>)>,
    }

    impl SctpPeer {
        fn create(
            local_addr: SocketAddr,
            remote_addr: SocketAddr,
            udp_rx: Receiver<BorrowedBuffer>,
            udp_tx: Sender<Vec<u8>>,
        ) -> Self {
            let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(8);
            let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(8);
            let (w2r_tx, w2r_rx) = mpsc::channel::<FileTransferMessage>();
            let addrs = NetworkAddrs {
                local_ip: Some(local_addr.ip()),
                remote_addr,
                local_addr,
            };
            thread::spawn(move || {
                network_loop((udp_rx, udp_tx), cmd_rx, evt_tx, 0, addrs);
            });
            let handler = FileHandler::new(cmd_tx, evt_rx, w2r_tx, w2r_rx);
            let network_tx = handler.network_tx();
            let (_, network_rx) = handler.take_receivers();
            Self {
                network_tx,
                network_rx,
            }
        }

        fn open_stream(&self) -> u16 {
            let (tx, rx) = mpsc::channel();
            self.network_tx
                .send(NetworkCommand::OpenStream { response_tx: tx })
                .expect("envío de OpenStream no debe fallar");
            rx.recv_timeout(Duration::from_secs(10))
                .expect("open_stream debe responder antes del timeout")
                .expect("open_stream no debe retornar error")
        }

        fn write(&self, stream_id: u16, data: Vec<u8>) {
            self.network_tx
                .send(NetworkCommand::WriteStream { stream_id, data })
                .expect("write_stream no debe fallar");
        }
    }

    // mocks
    /// mock de encoder que simula el comportamiento de openh264
    struct MockEncoder {
        pub encode_calls: usize,
        pub force_intra_calls: usize,
    }

    impl MockEncoder {
        fn new() -> Self {
            Self {
                encode_calls: 0,
                force_intra_calls: 0,
            }
        }
    }
    /// el encode devuelve un frame codificado fijo
    impl EncodeFrame for MockEncoder {
        type Error = EncodingError<openh264::Error>;

        fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error> {
            self.encode_calls += 1;
            Ok(EncodedFrame {
                data: vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xFF],
                dimensions: frame.dimensions(),
            })
        }

        fn force_intra_frame(&mut self) {
            self.force_intra_calls += 1;
        }
    }

    /// mock de decoder que simula el comportamiento de openh264
    struct MockDecoder {
        pub decode_calls: usize,
        pub reset_calls: usize,
        width: usize,
        height: usize,
    }

    impl MockDecoder {
        fn new(width: usize, height: usize) -> Self {
            Self {
                decode_calls: 0,
                reset_calls: 0,
                width,
                height,
            }
        }
    }
    /// el decode devuelve un frame RGB8 con ruido fijo, sin importar el input
    impl DecodeFrame for MockDecoder {
        type Error = MediaError;

        fn decode(&mut self, _frame: &EncodedFrame) -> Result<Option<FrameRgb8>, Self::Error> {
            self.decode_calls += 1;
            let data = vec![0u8; self.width * self.height * 3];
            Ok(Some(FrameRgb8::new(data, self.width, self.height).unwrap()))
        }

        fn reset_decoder(&mut self) -> Result<(), Self::Error> {
            self.reset_calls += 1;
            Ok(())
        }
    }

    /// mock de AudioPlayback que cuenta cuántas veces se llama a push_opus_packet
    struct MockAudioPlayback {
        pub push_calls: Arc<Mutex<usize>>,
    }

    impl MockAudioPlayback {
        fn new() -> Self {
            Self {
                push_calls: Arc::new(Mutex::new(0)),
            }
        }
    }

    impl AudioPlayback for MockAudioPlayback {
        type OutputDevice = ();
        type PlaybackStream = ();

        fn start_playback(&self, _device: ()) -> Result<(), String> {
            Ok(())
        }

        fn push_opus_packet(&self, _payload: &[u8]) {
            *self.push_calls.lock().unwrap() += 1;
        }
    }

    // ── unit tests ────────────────────────────────────────────────────────────

    /// Verifica el flujo completo de video en un solo hilo, sin red ni SRTP. captura → encode → fragmentar en paquetes RTP respetando el MTU →reensamblar el frame desde los paquetes → decode.
    #[test]
    fn test_video_rtp_pipeline() {
        let mut encoder = MockEncoder::new();
        let mut decoder = MockDecoder::new(320, 240);
        let mut packetizer = H264RtpPacketizer::new(1400, 96, 0xDEAD_BEEF);
        let mut assembler = RtpFrameAssembler::new(FrameAssemblerConfig {
            max_wait_time: Duration::from_millis(150),
            max_frames_buffered: 5,
            max_seq_gap: 50,
        });

        let frames: Vec<FrameRgb8> = (0..5u8)
            .map(|i| crear_noisy_frame(320, 240, i * 40))
            .collect();

        for (i, frame) in frames.iter().enumerate() {
            let encoded = encoder
                .encode(frame)
                .expect("encode no debe fallar con RGB valido");

            let rtp_packets = packetizer.packetize(&encoded.data, (i as u32) * 3000);
            assert!(
                !rtp_packets.is_empty(),
                "el packetizer debe producir al menos un paquete RTP"
            );

            let assembled = rtp_packets
                .iter()
                .filter_map(|pkt| assembler.add_packet(pkt))
                .next();

            if let Some((assembled_frame, _ts)) = assembled {
                decoder
                    .decode(&assembled_frame)
                    .expect("decode no debe fallar con un frame ensamblado valido");
            }
        }

        assert_eq!(
            encoder.encode_calls, 5,
            "encode debe llamarse una vez por frame"
        );
        assert!(
            decoder.decode_calls > 0,
            "al menos un frame debe llegar al decoder tras el ensamblado"
        );
    }

    /// Verifica la lógica de recuperación ante errores de decodificación. Refleja el comportamiento de decoding_loop en videopipeline.rs y verifica que ambas llamadas ocurren exactamente una vez y en orden.
    #[test]
    fn test_decoder_reset_and_pli_on_errors() {
        let mut encoder = MockEncoder::new();
        let mut decoder = MockDecoder::new(320, 240);
        let errores_despues_reset = 3;
        let mut error_count = 0;

        for _ in 0..errores_despues_reset {
            error_count += 1;

            if error_count >= errores_despues_reset {
                decoder
                    .reset_decoder()
                    .expect("reset_decoder no debe fallar tras acumular errores consecutivos");
                encoder.force_intra_frame();
                error_count = 0;
            }
        }

        assert_eq!(
            decoder.reset_calls, 1,
            "reset_decoder debe llamarse exactamente una vez"
        );
        assert_eq!(
            encoder.force_intra_calls, 1,
            "force_intra_frame debe llamarse exactamente una vez tras el reset"
        );
    }

    /// Verifica el flujo completo de audio en un solo hilo, sin hardware de audio.
    /// Recorre el camino que sigue el audio en producción: PCM → encode Opus → empaquetar en RTP → extraer payload del header RTP → entregar al `AudioPlayback`.
    #[test]
    fn test_audio_pipeline() {
        let mut opus_enc = Encoder::new(48000, Channels::Mono, Application::Voip).unwrap();
        let mut packetizer = OpusRtpPacketizer::new(111, 0xABCD_1234);
        let playback = MockAudioPlayback::new();

        for i in 0..5u32 {
            let pcm: Vec<i16> = (0..480)
                .map(|s| ((s as f32 * 0.05 * i as f32).sin() * 3000.0) as i16)
                .collect();
            let opus_payload = opus_enc
                .encode_vec(&pcm, 4000)
                .expect("encode opus no debe fallar con PCM válido");
            let rtp_packet = packetizer.packetize(&opus_payload);

            assert!(
                rtp_packet.len() > 12,
                "el paquete RTP debe tener header más payload Opus"
            );
            let payload = &rtp_packet[12..];

            playback.push_opus_packet(payload);
        }

        assert_eq!(
            *playback.push_calls.lock().unwrap(),
            5,
            "push_opus_packet debe llamarse una vez por paquete"
        );
    }

    /// Verifica el comportamiento del micrófono muteado.
    #[test]
    fn test_muted_audio_reaches_playback() {
        let playback = MockAudioPlayback::new();
        let silence_frame = vec![0xF8u8, 0xFF, 0xFE];

        playback.push_opus_packet(&silence_frame);

        assert_eq!(
            *playback.push_calls.lock().unwrap(),
            1,
            "el frame silencioso  debe llegar sin ser descartado"
        );
    }

    /// Verifica que `AudioManager` es thread-safe bajo acceso concurrente.
    #[test]
    fn test_audio_manager_concurrent_push() {
        let mut opus_encoder = Encoder::new(48000, Channels::Mono, Application::Voip)
            .expect("El encoder Opus debe crearse correctamente");
        let encoded_packet = opus_encoder
            .encode_vec(&vec![0i16; 480], 4000)
            .expect("La codificación del frame debe funcionar");
        let audio_manager =
            Arc::new(AudioManager::new().expect("AudioManager debe iniciarse correctamente"));
        let thread_handles: Vec<_> = (0..4)
            .map(|_| {
                let shared_manager = Arc::clone(&audio_manager);
                let packet_clone = encoded_packet.clone();

                thread::spawn(move || {
                    for _ in 0..25 {
                        shared_manager.push_opus_packet(&packet_clone);
                    }
                })
            })
            .collect();

        for handle in thread_handles {
            handle.join().expect("Ningún push debe hacer panic");
        }
    }

    //_____________________________________________________________________________________________________________________

    //  tests SRTP

    /// Verifica el ciclo completo protect → unprotect de SRTP.
    #[test]
    fn test_srtp_protect_unprotect() {
        let mut sender = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);
        let mut receiver = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);

        let rtp_original = crear_rtp_packet(1, 3000, TEST_SSRC, b"payload de prueba");

        let srtp = sender
            .protect(&rtp_original)
            .expect("protect no debe fallar con un paquete RTP válido");
        assert_eq!(
            srtp.len(),
            rtp_original.len() + 10,
            "SRTP debe agregar exactamente 10 bytes de auth tag"
        );

        let rtp_recuperado = receiver
            .unprotect(&srtp)
            .expect("unprotect no debe fallar con el mismo contexto SRTP");
        assert_eq!(
            rtp_recuperado, rtp_original,
            "el payload debe ser == al original tras el ciclo protect/unprotect"
        );
    }

    /// Verifica que SRTP detecta y rechaza paquetes manipulados.
    #[test]
    fn test_srtp_packet_manipulado_rejected() {
        let mut sender = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);
        let mut receiver = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);

        let rtp = crear_rtp_packet(1, 3000, TEST_SSRC, b"datos sensibles");
        let mut srtp = sender.protect(&rtp).unwrap();

        // modificar un byte del payload
        srtp[14] ^= 0xFF;

        let result = receiver.unprotect(&srtp);
        assert!(
            matches!(result, Err(SrtpError::AuthenticationFailed)),
            "un paquete manipulado debe ser rechazado con AuthenticationFailed"
        );
    }

    //  tests SRTCP

    /// Verifica el ciclo completo protect → unprotect de SRTCP con un SR.
    #[test]
    fn test_srtcp_protect_unprotect() {
        let mut sender = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);
        let mut receiver = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);

        let sr = Rtcp::nuevo_sr(
            TEST_SSRC,
            SenderInfo {
                ntp_timestamp: 0xAABBCCDDEEFF0011,
                rtp_timestamp: 0x12345678,
                packet_count: 100,
                octet_count: 50_000,
            },
            vec![],
        );

        let rtcp_bytes = sr.a_bytes();
        let srtcp = sender
            .protect(&rtcp_bytes)
            .expect("protect SRTCP no debe fallar con un SR válido");

        // SRTCP agrega: SRTCP index (4 bytes) + auth tag (10 bytes)
        assert!(
            srtcp.len() > rtcp_bytes.len(),
            "el paquete SRTCP debe ser más largo que el RTCP original"
        );

        let rtcp_recuperado = receiver
            .unprotect(&srtcp)
            .expect("unprotect SRTCP no debe fallar con el mismo contexto");

        assert_eq!(
            rtcp_recuperado, rtcp_bytes,
            "el SR recuperado debe ser idéntico al original"
        );
    }

    /// Verifica el ciclo protect → unprotect de SRTCP con un PLI.
    /// El PLI es el paquete RTCP más frecuente en la llamada: se envía cada vez que el decoder falla y necesita un keyframe del remoto.
    #[test]
    fn test_srtcp_protect_unprotect_pli() {
        let ssrc_media = 0xDEADBEEF;
        let mut sender = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);
        let mut receiver = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);

        let pli = Rtcp::nuevo_pli(TEST_SSRC, ssrc_media);
        let rtcp_bytes = pli.a_bytes();

        let srtcp = sender
            .protect(&rtcp_bytes)
            .expect("protect SRTCP no debe fallar con un PLI válido");
        let rtcp_recuperado = receiver
            .unprotect(&srtcp)
            .expect("unprotect SRTCP no debe fallar");

        // verificar que el PLI se puede parsear correctamente tras el ciclo
        let pli_recuperado =
            Rtcp::desde_bytes(&rtcp_recuperado).expect("el PLI recuperado debe ser parseable");
        assert!(
            pli_recuperado.es_pli(),
            "el paquete recuperado debe ser un PLI"
        );
        assert_eq!(pli_recuperado.ssrc_emisor, TEST_SSRC);
        assert_eq!(pli_recuperado.ssrc_media, Some(ssrc_media));
    }

    /// Verifica que SRTCP rechaza paquetes RTCP manipulados.
    #[test]
    fn test_srtcp_packet_manipulado_rejected() {
        let mut sender = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);
        let mut receiver = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, TEST_SSRC);

        let bye = Rtcp::nuevo_bye(TEST_SSRC, Some("fin de llamada".into()));
        let mut srtcp = sender.protect(&bye.a_bytes()).unwrap();

        // manipular un byte del payload cifrado
        srtcp[10] ^= 0xFF;

        let result = receiver.unprotect(&srtcp);
        assert!(
            matches!(result, Err(SrtpError::AuthenticationFailed)),
            "un paquete RTCP manipulado debe ser rechazado"
        );
    }

    //__________________________________________________________________________________________________________________

    /// TEST DE INTEGRACION ( video + audio + SRTP + SRTCP + SCTP ) Simula una llamada en curso replicando los threads de BidirectionalMediaPipeline.
    /// Levanta 8 threads, 5 de video, 3 de audio, 2 de rtcp y 2 de sctp conectados por los mismos canales mpsc que usa el código de producción
    #[test]
    fn test_full_call_pipeline_thread_communication() {
        const VIDEO_FRAMES: usize = 15;
        const AUDIO_PACKETS: usize = 20;
        const SCTP_CHUNKS: usize = 5;
        const WIDTH: usize = 320;
        const HEIGHT: usize = 240;

        //setup SCTP
        let (addr1, addr2) = alloc_addr_pair();
        let ((sctp_p1_tx, sctp_p1_rx), (sctp_p2_tx, sctp_p2_rx)) = MockUdpPair::new().split();
        let sctp_sender_peer = SctpPeer::create(addr1, addr2, sctp_p1_rx, sctp_p1_tx);
        let sctp_receiver_peer = SctpPeer::create(addr2, addr1, sctp_p2_rx, sctp_p2_tx);

        // dar tiempo al handshake SCTP antes de empezar a enviar
        thread::sleep(Duration::from_millis(500));

        let sctp_stream = sctp_sender_peer.open_stream();
        thread::sleep(Duration::from_millis(100));

        let sctp_chunks_received = Arc::new(Mutex::new(0usize));

        // canales de video
        let (frame_tx, frame_rx) = mpsc::sync_channel::<FrameRgb8>(2);
        let (encoded_tx, encoded_rx) = mpsc::sync_channel::<(EncodedFrame, u32)>(2);
        let (rtp_vid_tx, rtp_vid_rx) = mpsc::sync_channel::<Vec<u8>>(50);
        let (assembled_tx, assembled_rx) = mpsc::channel::<(EncodedFrame, u32)>();
        let (display_tx, display_rx) = mpsc::channel::<FrameRgb8>();

        // canales de audio
        let (opus_tx, opus_rx) = mpsc::sync_channel::<Vec<u8>>(10);
        let (rtp_aud_tx, rtp_aud_rx) = mpsc::sync_channel::<Vec<u8>>(50);

        let (srtcp_tx, srtcp_rx) = mpsc::sync_channel::<Vec<u8>>(10);

        let audio_manager = Arc::new(AudioManager::new().unwrap());
        let audio_processed = Arc::new(Mutex::new(0usize));
        let srs_received = Arc::new(Mutex::new(0usize));

        // threadcapture
        let capture = thread::spawn(move || {
            for i in 0..VIDEO_FRAMES as u8 {
                frame_tx
                    .send(crear_noisy_frame(WIDTH, HEIGHT, i * 15))
                    .unwrap();
            }
        });

        // thread encoding
        let encoding = thread::spawn(move || {
            let mut encoder = MockEncoder::new();
            encoder.force_intra_frame();
            let mut ts: u32 = 0;

            while let Ok(frame) = frame_rx.recv() {
                let encoded = encoder
                    .encode(&frame)
                    .expect("encode no debe fallar dentro del thread de encoding");
                encoded_tx.send((encoded, ts)).unwrap();
                ts = ts.wrapping_add(3000);
            }
        });

        // thread sending
        let sending = thread::spawn(move || {
            let mut packetizer = H264RtpPacketizer::new(1400, 96, 0xAABBCCDD);
            let mut srtp = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0xAABBCCDD);

            while let Ok((encoded, ts)) = encoded_rx.recv() {
                for rtp_pkt in packetizer.packetize(&encoded.data, ts) {
                    let srtp_pkt = srtp
                        .protect(&rtp_pkt)
                        .expect("SRTP protect no debe fallar en el thread de sending");
                    rtp_vid_tx.send(srtp_pkt).unwrap();
                }
            }
        });

        // receiving thread
        let receiving = thread::spawn(move || {
            let mut srtp = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0xAABBCCDD);
            let mut assembler = RtpFrameAssembler::new(FrameAssemblerConfig {
                max_wait_time: Duration::from_millis(150),
                max_frames_buffered: 5,
                max_seq_gap: 50,
            });

            while let Ok(srtp_pkt) = rtp_vid_rx.recv() {
                let rtp_pkt = srtp
                    .unprotect(&srtp_pkt)
                    .expect("SRTP unprotect no debe fallar con paquetes válidos");
                if let Some((assembled, ts)) = assembler.add_packet(&rtp_pkt) {
                    assembled_tx.send((assembled, ts)).unwrap();
                }
            }
        });

        // decoding thread
        let decoding = thread::spawn(move || {
            let mut decoder = MockDecoder::new(WIDTH, HEIGHT);

            while let Ok((assembled, _ts)) = assembled_rx.recv() {
                if let Some(frame) = decoder
                    .decode(&assembled)
                    .expect("decode no debe fallar dentro del thread de decoding")
                {
                    display_tx.send(frame).unwrap();
                }
            }
        });

        // audio capture thread
        let audio_capture = thread::spawn(move || {
            let mut enc = OpusEncoder::new(48000, Channels::Mono, Application::Voip).unwrap();

            for i in 0..AUDIO_PACKETS as u32 {
                let pcm: Vec<i16> = (0..480)
                    .map(|s| ((s as f32 * 0.05 * i as f32).sin() * 3000.0) as i16)
                    .collect();
                opus_tx
                    .send(
                        enc.encode_vec(&pcm, 4000)
                            .expect("encode Opus no debe fallar en el thread de audio capture"),
                    )
                    .unwrap();
            }
        });

        // thread audio sending
        let audio_sending = thread::spawn(move || {
            let mut packetizer = OpusRtpPacketizer::new(111, 0x11223344);
            let mut srtp = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0x11223344);

            while let Ok(payload) = opus_rx.recv() {
                let rtp_pkt = packetizer.packetize(&payload);
                let srtp_pkt = srtp
                    .protect(&rtp_pkt)
                    .expect("SRTP protect no debe fallar en audio sending");
                rtp_aud_tx.send(srtp_pkt).unwrap();
            }
        });

        // audio decoding thread
        let manager_clone = Arc::clone(&audio_manager);
        let counter_clone = Arc::clone(&audio_processed);
        let audio_decoding = thread::spawn(move || {
            let mut srtp = SrtpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0x11223344);

            while let Ok(srtp_pkt) = rtp_aud_rx.recv() {
                let rtp_pkt = srtp
                    .unprotect(&srtp_pkt)
                    .expect("SRTP unprotect no debe fallar en audio decoding");
                assert!(
                    rtp_pkt.len() > 12,
                    "el paquete RTP debe tener header y payload"
                );
                manager_clone.push_opus_packet(&rtp_pkt[12..]);
                *counter_clone.lock().unwrap() += 1;
            }
        });

        //thread: RTCP sender (genera SR cifrados con SRTCP)
        let rtcp_sending = thread::spawn(move || {
            let mut srtcp = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0xAABBCCDD);

            for i in 0..3u32 {
                let sr = Rtcp::nuevo_sr(
                    0xAABBCCDD,
                    SenderInfo {
                        ntp_timestamp: 0xAABBCCDDEEFF0011_u64.wrapping_add(i as u64),
                        rtp_timestamp: i * 3000,
                        packet_count: i * 5,
                        octet_count: i * 5 * 100,
                    },
                    vec![],
                );
                let srtcp_pkt = srtcp
                    .protect(&sr.a_bytes())
                    .expect("SRTCP protect no debe fallar para el SR");
                srtcp_tx.send(srtcp_pkt).unwrap();
            }
        });

        // RTCP receiver (descifra SRTCP + parsea SR)
        let srs_clone = Arc::clone(&srs_received);
        let rtcp_receiving = thread::spawn(move || {
            let mut srtcp = SrtcpContext::new(TEST_MASTER_KEY, TEST_MASTER_SALT, 0xAABBCCDD);

            while let Ok(srtcp_pkt) = srtcp_rx.recv() {
                let rtcp_bytes = srtcp
                    .unprotect(&srtcp_pkt)
                    .expect("SRTCP unprotect no debe fallar con paquetes válidos");
                let rtcp =
                    Rtcp::desde_bytes(&rtcp_bytes).expect("el SR descifrado debe ser parseable");
                assert!(rtcp.es_sr(), "el paquete RTCP debe ser un SR");
                assert_eq!(rtcp.ssrc_emisor, 0xAABBCCDD);
                *srs_clone.lock().unwrap() += 1;
            }
        });

        // SCTP sender thread
        let sctp_chunk_payload: Vec<u8> = vec![0xAB; 512];
        let sctp_chunk_payload_clone = sctp_chunk_payload.clone();
        let sctp_sending = thread::spawn(move || {
            for seq in 0..SCTP_CHUNKS as u64 {
                sctp_sender_peer.write(
                    sctp_stream,
                    build_chunk_packet(seq, &sctp_chunk_payload_clone),
                );
            }
        });

        // SCTP receiving thread
        let chunk_type = load_u8_or_default("sctp", "file_message_type_chunk", 0x11);
        let sctp_payload_len = sctp_chunk_payload.len();
        let sctp_chunk_size = 1 + 8 + sctp_payload_len;
        let sctp_count_clone = Arc::clone(&sctp_chunks_received);
        let sctp_receiving = thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            let mut received: usize = 0;

            while received < SCTP_CHUNKS {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match sctp_receiver_peer
                    .network_rx
                    .recv_timeout(remaining.min(Duration::from_millis(200)))
                {
                    Ok((_, data)) if !data.is_empty() && data[0] == chunk_type => {
                        // iterar el evento chunk por chunk para manejar batching
                        let mut offset = 0;
                        while offset + sctp_chunk_size <= data.len()
                            && data[offset] == chunk_type
                            && received < SCTP_CHUNKS
                        {
                            let seq = u64::from_be_bytes(
                                data[offset + 1..offset + 9].try_into().unwrap(),
                            );
                            assert_eq!(
                                seq, received as u64,
                                "chunk SCTP {} llegó fuera de orden (seq={})",
                                received, seq
                            );
                            assert_eq!(
                                &data[offset + 9..offset + sctp_chunk_size],
                                sctp_chunk_payload.as_slice(),
                                "payload del chunk SCTP {} no coincide",
                                received
                            );
                            received += 1;
                            offset += sctp_chunk_size;
                        }
                    }
                    Ok(_) => {} // evento de otro tipo (handshake, etc.)
                    Err(_) => break,
                }
            }
            *sctp_count_clone.lock().unwrap() = received;
        });

        capture.join().expect("thread capture no debe hacer panic");
        encoding
            .join()
            .expect("thread encoding no debe hacer panic");
        sending.join().expect("thread sending no debe hacer panic");
        receiving
            .join()
            .expect("thread receiving no debe hacer panic");
        decoding
            .join()
            .expect("thread decoding no debe hacer panic");
        audio_capture
            .join()
            .expect("thread audio_capture no debe hacer panic");
        audio_sending
            .join()
            .expect("thread audio_sending no debe hacer panic");
        audio_decoding
            .join()
            .expect("thread audio_decoding no debe hacer panic");
        rtcp_sending
            .join()
            .expect("thread rtcp_sending no debe hacer panic");
        rtcp_receiving
            .join()
            .expect("thread rtcp_receiving no debe hacer panic");
        sctp_sending
            .join()
            .expect("thread sctp_sending no debe hacer panic");
        sctp_receiving
            .join()
            .expect("thread sctp_receiving no debe hacer panic");

        // verificando resultados
        let mut video_frames_at_display = 0;
        while let Ok(frame) = display_rx.try_recv() {
            assert_eq!(frame.dimensions(), (WIDTH, HEIGHT));
            assert_eq!(frame.data().len(), WIDTH * HEIGHT * 3);
            video_frames_at_display += 1;
        }
        assert!(
            video_frames_at_display > 0,
            "al menos un frame de video debe llegar al display tras pasar por SRTP"
        );

        assert_eq!(
            *audio_processed.lock().unwrap(),
            AUDIO_PACKETS,
            "todos los paquetes de audio deben procesarse a través de SRTP"
        );

        assert_eq!(
            *srs_received.lock().unwrap(),
            3,
            "los 3 Sender Reports deben llegar íntegros a través de SRTCP"
        );

        assert_eq!(
            *sctp_chunks_received.lock().unwrap(),
            SCTP_CHUNKS,
            "los {} chunks SCTP deben llegar íntegros mientras corre la llamada",
            SCTP_CHUNKS
        );
    }

    /// Verifica que el mecanismo de shutdown detiene todos los threads correctamente.
    #[test]
    fn test_shutdown_stops_all_threads() {
        let shutdown = Arc::new(RwLock::new(false));

        let (frame_tx, frame_rx) = mpsc::sync_channel::<FrameRgb8>(2);
        let (encoded_tx, encoded_rx) = mpsc::sync_channel::<(EncodedFrame, u32)>(2);

        let shutdown_enc = Arc::clone(&shutdown);
        let encoding = thread::spawn(move || {
            let mut encoder = MockEncoder::new();
            let mut ts: u32 = 0;
            loop {
                if *shutdown_enc.read().unwrap() {
                    break;
                }
                match frame_rx.try_recv() {
                    Ok(frame) => {
                        let encoded = encoder
                            .encode(&frame)
                            .expect("encode no debe fallar dentro del thread de encoding");
                        let _ = encoded_tx.try_send((encoded, ts));
                        ts = ts.wrapping_add(3000);
                    }
                    Err(_) => thread::sleep(Duration::from_millis(5)),
                }
            }
        });

        let shutdown_send = Arc::clone(&shutdown);
        let sending = thread::spawn(move || {
            let mut packetizer = H264RtpPacketizer::new(1400, 96, 0xAABBCCDD);
            loop {
                if *shutdown_send.read().unwrap() {
                    break;
                }
                match encoded_rx.try_recv() {
                    Ok((encoded, ts)) => {
                        let _ = packetizer.packetize(&encoded.data, ts);
                    }
                    Err(_) => thread::sleep(Duration::from_millis(5)),
                }
            }
        });

        for i in 0..5u8 {
            frame_tx.send(crear_noisy_frame(320, 240, i * 30)).unwrap();
        }

        thread::sleep(Duration::from_millis(50));
        *shutdown.write().unwrap() = true;

        encoding
            .join()
            .expect("thread encoding no debe hacer panic tras el shutdown");
        sending
            .join()
            .expect("thread sending no debe hacer panic tras el shutdown");
    }
}
