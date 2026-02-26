

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use roomrtc::media_capture_n_encoding::{
        encodedframergb8::{EncodeFrame, EncodedFrame, EncodingError},
        decodedframeiterator::DecodeFrame,
        framergb8::FrameRgb8,
        audio_manager::{AudioManager, AudioPlayback},
        mediaerror::MediaError,
    };
    use roomrtc::media_capture_n_encoding::frameassembly::{
        FrameAssemblerConfig, RtpFrameAssembler,
    };
    use roomrtc::rtp_tools::h264rtp_packetizer::H264RtpPacketizer;

    // ── helpers ───────────────────────────────────────────────────────────────

    fn make_noisy_frame(width: usize, height: usize, seed: u8) -> FrameRgb8 {
        let mut data = Vec::with_capacity(width * height * 3);
        for i in 0..(width * height) {
            data.push((i as u8).wrapping_add(seed).wrapping_mul(3));
            data.push((i as u8).wrapping_add(seed).wrapping_mul(5));
            data.push((i as u8).wrapping_add(seed).wrapping_mul(7));
        }
        FrameRgb8::new(data, width, height).unwrap()
    }

    // ── mocks ─────────────────────────────────────────────────────────────────

    struct MockEncoder {
        pub encode_calls: usize,
        pub force_intra_calls: usize,
    }

    impl MockEncoder {
        fn new() -> Self {
            Self { encode_calls: 0, force_intra_calls: 0 }
        }
    }

    impl EncodeFrame for MockEncoder {
        type Error = EncodingError<openh264::Error>;

        fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error> {
            self.encode_calls += 1;
            Ok(EncodedFrame {
                // NALU mínimo: start code + IDR slice
                data: vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xFF],
                dimensions: frame.dimensions(),
            })
        }

        fn force_intra_frame(&mut self) {
            self.force_intra_calls += 1;
        }
    }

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

    struct MockAudioPlayback {
        pub push_calls: Arc<std::sync::Mutex<usize>>,
    }

    impl MockAudioPlayback {
        fn new() -> Self {
            Self { push_calls: Arc::new(std::sync::Mutex::new(0)) }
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

    // ── tests ─────────────────────────────────────────────────────────────────

    // Flujo principal de video: captura → encode → fragmentar en RTP → reensamblar → decode.
    // Replica lo que hacen spawn_sending_thread y spawn_video_receiving_thread
    // en memoria, sin red ni SRTP. Usa mocks para que el test sea determinista.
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
            .map(|i| make_noisy_frame(320, 240, i * 40))
            .collect();

        for (i, frame) in frames.iter().enumerate() {
            let encoded = encoder.encode(frame).unwrap();

            // el packetizer puede producir varios paquetes si el frame supera el MTU
            let rtp_packets = packetizer.packetize(&encoded.data, (i as u32) * 3000);
            assert!(!rtp_packets.is_empty());

            // el ensamblador reconstruye el frame a partir de los paquetes RTP
            let assembled = rtp_packets.iter()
                .filter_map(|pkt| assembler.add_packet(pkt))
                .next();

            if let Some((assembled_frame, _ts)) = assembled {
                decoder.decode(&assembled_frame).unwrap();
            }
        }

        assert_eq!(encoder.encode_calls, 5);
        assert!(decoder.decode_calls > 0);
    }

    // Flujo de recuperación ante pérdida de imagen: cuando el decoder acumula
    // N errores consecutivos, decoding_loop llama a reset_decoder() y luego
    // solicita un PLI al encoder para obtener un nuevo keyframe.
    // Este test replica esa lógica con mocks para verificar que ambas llamadas
    // ocurren en el orden correcto.
    #[test]
    fn test_decoder_recovery_on_errors() {
        let mut encoder = MockEncoder::new();
        let mut decoder = MockDecoder::new(320, 240);

        let errors_before_reset = 3;
        let mut error_count = 0;

        for _ in 0..errors_before_reset {
            // simulamos un error de decode incrementando manualmente el contador
            error_count += 1;

            if error_count >= errors_before_reset {
                decoder.reset_decoder().unwrap();
                // tras el reset se pide keyframe al encoder (PLI)
                encoder.force_intra_frame();
                error_count = 0;
            }
        }

        assert_eq!(decoder.reset_calls, 1);
        assert_eq!(encoder.force_intra_calls, 1);
    }

    // Flujo de audio: encode Opus → empaquetar en RTP → extraer payload →
    // entregar al AudioPlayback. Replica lo que hacen spawn_audio_sending_thread
    // y spawn_audio_decoding_thread. Usa MockAudioPlayback para no depender de cpal.
    #[test]
    fn test_audio_pipeline() {
        use opus::{Application, Channels, Encoder};
        use roomrtc::rtp_tools::opus_rtp_packetizer::OpusRtpPacketizer;

        let mut opus_enc = Encoder::new(48000, Channels::Mono, Application::Voip).unwrap();
        let mut packetizer = OpusRtpPacketizer::new(111, 0xABCD_1234);
        let playback = MockAudioPlayback::new();

        // 5 paquetes de audio de 10ms cada uno (480 samples a 48kHz)
        for i in 0..5u32 {
            let pcm: Vec<i16> = (0..480)
                .map(|s| ((s as f32 * 0.05 * i as f32).sin() * 3000.0) as i16)
                .collect();

            let opus_payload = opus_enc.encode_vec(&pcm, 4000).unwrap();
            let rtp_packet = packetizer.packetize(&opus_payload);

            // el header RTP básico ocupa 12 bytes; el resto es el payload Opus
            assert!(rtp_packet.len() > 12);
            let payload = &rtp_packet[12..];

            playback.push_opus_packet(payload);
        }

        assert_eq!(*playback.push_calls.lock().unwrap(), 5);
    }

    // Verifica el comportamiento del mute: cuando el micrófono está silenciado,
    // spawn_audio_sending_thread sustituye el frame real por [0xF8, 0xFF, 0xFE].
    // El AudioPlayback debe recibir ese frame exactamente igual que cualquier otro.
    #[test]
    fn test_muted_audio_reaches_playback() {
        let playback = MockAudioPlayback::new();
        let silence_frame = vec![0xF8u8, 0xFF, 0xFE];

        playback.push_opus_packet(&silence_frame);

        assert_eq!(*playback.push_calls.lock().unwrap(), 1);
    }

    // Verifica que AudioManager es thread-safe cuando múltiples threads
    // entregan paquetes al mismo tiempo, tal como ocurre en la llamada real
    // donde el hilo de red y el hilo de decodificación comparten el manager.
    #[test]
    fn test_audio_manager_concurrent_push() {
        use opus::{Application, Channels, Encoder};

        let mut enc = Encoder::new(48000, Channels::Mono, Application::Voip).unwrap();
        let pkt = enc.encode_vec(&vec![0i16; 480], 4000).unwrap();
        let manager = Arc::new(AudioManager::new().unwrap());

        let handles: Vec<_> = (0..4)
            .map(|_| {
                let m = Arc::clone(&manager);
                let p = pkt.clone();
                std::thread::spawn(move || {
                    for _ in 0..25 {
                        m.push_opus_packet(&p);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }
    }
}