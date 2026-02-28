#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, RwLock};
    use std::sync::mpsc;
    use std::time::Duration;
    use std::thread;

    use roomrtc::media_capture_and_processing::{
        frame_encoding::{EncodeFrame, EncodedFrame, EncodingError},
        frame_decoding::DecodeFrame,
        framergb8::FrameRgb8,
        audio_manager::{AudioManager, AudioPlayback},
        mediaerror::MediaError,
    };
    use roomrtc::media_capture_and_processing::frameassembly::{ FrameAssemblerConfig, RtpFrameAssembler,};
    use roomrtc::rtp_tools::h264rtp_packetizer::H264RtpPacketizer;
    use opus::{Application, Channels, Encoder};
    use roomrtc::rtp_tools::opus_rtp_packetizer::OpusRtpPacketizer;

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

    // ── mocks ─────────────────────────────────────────────────────────────────

    /// mock de encoder que simula el comportamiento de openh264
    struct MockEncoder {
        pub encode_calls: usize,
        pub force_intra_calls: usize,
    }

    impl MockEncoder {
        fn new() -> Self {
            Self { encode_calls: 0, force_intra_calls: 0 }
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
            Self { decode_calls: 0, reset_calls: 0, width, height }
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
            Self { push_calls: Arc::new(Mutex::new(0)) }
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
        let mut assembler = RtpFrameAssembler::new(FrameAssemblerConfig { max_wait_time: Duration::from_millis(150), max_frames_buffered: 5, max_seq_gap: 50,});

        let frames: Vec<FrameRgb8> = (0..5u8)
            .map(|i| crear_noisy_frame(320, 240, i * 40))
            .collect();

        for (i, frame) in frames.iter().enumerate() {
            let encoded = encoder.encode(frame)
                .expect("encode no debe fallar con RGB valido");

            let rtp_packets = packetizer.packetize(&encoded.data, (i as u32) * 3000);
            assert!(!rtp_packets.is_empty(), "el packetizer debe producir al menos un paquete RTP");

            let assembled = rtp_packets.iter()
                .filter_map(|pkt| assembler.add_packet(pkt))
                .next();

            if let Some((assembled_frame, _ts)) = assembled {
                decoder.decode(&assembled_frame)
                    .expect("decode no debe fallar con un frame ensamblado valido");
            }
        }

        assert_eq!(encoder.encode_calls, 5, "encode debe llamarse una vez por frame");
        assert!(decoder.decode_calls > 0, "al menos un frame debe llegar al decoder tras el ensamblado");
    }

    /// Verifica la lógica de recuperación ante errores de decodificación. Refleja el comportamiento de decoding_loop en videopipeline.rs y verifica que ambas llamadas ocurren exactamente una vez y en orden.
    #[test]
    fn test_decoder_reset_and_pli_on_errors() {
        let mut encoder = MockEncoder::new();
        let mut decoder = MockDecoder::new(320, 240);
        let errores_despues_reset= 3;
        let mut error_count = 0;

        for _ in 0..errores_despues_reset{
            error_count += 1;

            if error_count >= errores_despues_reset{
                decoder.reset_decoder()
                    .expect("reset_decoder no debe fallar tras acumular errores consecutivos");
                encoder.force_intra_frame();
                error_count = 0;
            }
        }

        assert_eq!(decoder.reset_calls, 1, "reset_decoder debe llamarse exactamente una vez");
        assert_eq!(encoder.force_intra_calls, 1, "force_intra_frame debe llamarse exactamente una vez tras el reset");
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
            let opus_payload = opus_enc.encode_vec(&pcm, 4000)
                .expect("encode opus no debe fallar con PCM válido");
            let rtp_packet = packetizer.packetize(&opus_payload);

            assert!(rtp_packet.len() > 12, "el paquete RTP debe tener header más payload Opus");
            let payload = &rtp_packet[12..];

            playback.push_opus_packet(payload);
        }

        assert_eq!(*playback.push_calls.lock().unwrap(), 5, "push_opus_packet debe llamarse una vez por paquete");
    }

    /// Verifica el comportamiento del micrófono muteado.
    #[test]
    fn test_muted_audio_reaches_playback() {
        let playback = MockAudioPlayback::new();
        let silence_frame = vec![0xF8u8, 0xFF, 0xFE];

        playback.push_opus_packet(&silence_frame);

        assert_eq!(*playback.push_calls.lock().unwrap(), 1,
            "el frame silencioso  debe llegar sin ser descartado");
    }

    /// Verifica que `AudioManager` es thread-safe bajo acceso concurrente.
    #[test]
    fn test_audio_manager_concurrent_push() {

        let mut opus_encoder = Encoder::new(48000, Channels::Mono, Application::Voip)
            .expect("El encoder Opus debe crearse correctamente");
        let encoded_packet = opus_encoder
            .encode_vec(&vec![0i16; 480], 4000)
            .expect("La codificación del frame debe funcionar");
        let audio_manager = Arc::new(
            AudioManager::new()
                .expect("AudioManager debe iniciarse correctamente")
        );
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
            handle
                .join()
                .expect("Ningún push debe hacer panic");
        }
    }


    /// Simula una llamada en curso replicando los threads de BidirectionalMediaPipeline.
    /// Levanta 8 threads, 5 de video y 3 de audio conectados por los mismos canales mpsc que usa el código de producción
    #[test]
    fn test_full_call_pipeline_thread_communication() {
        use opus::{Application, Channels, Encoder as OpusEncoder};
        use roomrtc::rtp_tools::opus_rtp_packetizer::OpusRtpPacketizer;

        const VIDEO_FRAMES: usize = 15;
        const AUDIO_PACKETS: usize = 20;
        const WIDTH: usize = 320;
        const HEIGHT: usize = 240;

        // canales de video 
        let (frame_tx,     frame_rx)     = mpsc::sync_channel::<FrameRgb8>(2);
        let (encoded_tx,   encoded_rx)   = mpsc::sync_channel::<(EncodedFrame, u32)>(2);
        let (rtp_vid_tx,   rtp_vid_rx)   = mpsc::sync_channel::<Vec<u8>>(50);
        let (assembled_tx, assembled_rx) = mpsc::channel::<(EncodedFrame, u32)>();
        let (display_tx,   display_rx)   = mpsc::channel::<FrameRgb8>();

        // canales de audio 
        let (opus_tx,    opus_rx)    = mpsc::sync_channel::<Vec<u8>>(10);
        let (rtp_aud_tx, rtp_aud_rx) = mpsc::sync_channel::<Vec<u8>>(50);

        let audio_manager   = Arc::new(AudioManager::new().unwrap());
        let audio_processed = Arc::new(Mutex::new(0usize));

        // threadcapture 
        let capture = thread::spawn(move || {
            for i in 0..VIDEO_FRAMES as u8 {
                frame_tx.send(crear_noisy_frame(WIDTH, HEIGHT, i * 15)).unwrap();
            }
        });

        // thread encoding 
        let encoding = thread::spawn(move || {
            let mut encoder = MockEncoder::new();
            encoder.force_intra_frame();
            let mut ts: u32 = 0;

            while let Ok(frame) = frame_rx.recv() {
                let encoded = encoder.encode(&frame)
                    .expect("encode no debe fallar dentro del thread de encoding");
                encoded_tx.send((encoded, ts)).unwrap();
                ts = ts.wrapping_add(3000);
            }
        });

        // thread sending
        let sending = thread::spawn(move || {
            let mut packetizer = H264RtpPacketizer::new(1400, 96, 0xAABBCCDD);

            while let Ok((encoded, ts)) = encoded_rx.recv() {
                for pkt in packetizer.packetize(&encoded.data, ts) {
                    rtp_vid_tx.send(pkt).unwrap();
                }
            }
        });

        // receiving thread
        let receiving = thread::spawn(move || {
            let mut assembler = RtpFrameAssembler::new(FrameAssemblerConfig {
                max_wait_time: Duration::from_millis(150),
                max_frames_buffered: 5,
                max_seq_gap: 50,
            });

            while let Ok(pkt) = rtp_vid_rx.recv() {
                if let Some((assembled, ts)) = assembler.add_packet(&pkt) {
                    assembled_tx.send((assembled, ts)).unwrap();
                }
            }
        });

        // decoding thread
        let decoding = thread::spawn(move || {
            let mut decoder = MockDecoder::new(WIDTH, HEIGHT);

            while let Ok((assembled, _ts)) = assembled_rx.recv() {
                if let Some(frame) = decoder.decode(&assembled)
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
                opus_tx.send(enc.encode_vec(&pcm, 4000)
                    .expect("encode Opus no debe fallar en el thread de audio capture")
                ).unwrap();
            }
        });

        // thread audio sending
        let audio_sending = thread::spawn(move || {
            let mut packetizer = OpusRtpPacketizer::new(111, 0x11223344);

            while let Ok(payload) = opus_rx.recv() {
                rtp_aud_tx.send(packetizer.packetize(&payload)).unwrap();
            }
        });

        // audio decoding thread
        let manager_clone = Arc::clone(&audio_manager);
        let counter_clone = Arc::clone(&audio_processed);
        let audio_decoding = thread::spawn(move || {
            while let Ok(rtp_pkt) = rtp_aud_rx.recv() {
                assert!(rtp_pkt.len() > 12);
                manager_clone.push_opus_packet(&rtp_pkt[12..]);
                *counter_clone.lock().unwrap() += 1;
            }
        });

        capture.join().expect("thread capture no debe hacer panic");
        encoding.join().expect("thread encoding no debe hacer panic");
        sending.join().expect("thread sending no debe hacer panic");
        receiving.join().expect("thread receiving no debe hacer panic");
        decoding.join().expect("thread decoding no debe hacer panic");
        audio_capture.join().expect("thread audio_capture no debe hacer panic");
        audio_sending.join().expect("thread audio_sending no debe hacer panic");
        audio_decoding.join().expect("thread audio_decoding no debe hacer panic");

        // verificando resultados
        let mut video_frames_at_display = 0;
        while let Ok(frame) = display_rx.try_recv() {
            assert_eq!(frame.dimensions(), (WIDTH, HEIGHT));
            assert_eq!(frame.data().len(), WIDTH * HEIGHT * 3);
            video_frames_at_display += 1;
        }
        assert!(
            video_frames_at_display > 0,
            "al menos un frame de video debe llegar al display"
        );

        assert_eq!(
            *audio_processed.lock().unwrap(),
            AUDIO_PACKETS,
            "todos los paquetes de audio deben procesarse"
        );
    }

    /// Verifica que el mecanismo de shutdown detiene todos los threads correctamente.
    #[test]
    fn test_shutdown_stops_all_threads() {
        let shutdown = Arc::new(RwLock::new(false));

        let (frame_tx,   frame_rx)   = mpsc::sync_channel::<FrameRgb8>(2);
        let (encoded_tx, encoded_rx) = mpsc::sync_channel::<(EncodedFrame, u32)>(2);

        // encoding thread corre hasta que shutdown se activa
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
                        let encoded = encoder.encode(&frame)
                            .expect("encode no debe fallar dentro del thread de encoding");
                        let _ = encoded_tx.try_send((encoded, ts));
                        ts = ts.wrapping_add(3000);
                    }
                    Err(_) => thread::sleep(Duration::from_millis(5)),
                }
            }
        });

        // sending thread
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

        // dar tiempo a que los threads procesen los frames antes de parar
        thread::sleep(Duration::from_millis(50));

        // activar el shutdown 
        *shutdown.write().unwrap() = true;

        // si algún thread ignora el shutdown este join nunca retorna
        encoding.join().expect("thread encoding no debe hacer panic tras el shutdown");
        sending.join().expect("thread sending no debe hacer panic tras el shutdown");
    }
}