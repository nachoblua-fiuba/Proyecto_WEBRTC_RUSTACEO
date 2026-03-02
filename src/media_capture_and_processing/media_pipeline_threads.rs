use super::frame_encoding::{EncodeFrame, EncodedFrame};
use super::framergb8::{FrameRgb8, GenerateFrameRgb8};
use crate::config::utils::{load_int_or_default, load_u8_or_default, load_usize_or_default};
use crate::logging::logger::Logger;
use crate::media_capture_and_processing::avsync::SharedAVSync;
use crate::media_capture_and_processing::frameassembly::{FrameAssemblerConfig, RtpFrameAssembler};
use crate::media_capture_and_processing::framejitterbuffer::FrameJitterBuffer;
use crate::media_capture_and_processing::media_pipeline::{
    BidirectionalMediaPipeline, RtcpChannels, RtcpHandlerContext, RtcpMessage, RtcpStatsTrackers,
    SrtcpContexts, SsrcConfig,
};
use crate::media_capture_and_processing::mediaerror::MediaError;
use crate::media_capture_and_processing::utils::{self, BorrowedBuffer};
use crate::rtp_tools::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp_tools::rtcp_stats::RtcpStatsTracker;
use crate::rtp_tools::srtp::SrtpContext;

use super::frame_decoding::DecodeFrame;
use std::sync::mpsc::{Receiver, Sender, SyncSender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::sleep;
use std::time::{Duration, Instant};

impl BidirectionalMediaPipeline {
    pub(crate) fn capture_loop<S: GenerateFrameRgb8>(
        buffer: Arc<RwLock<Option<(FrameRgb8, u32)>>>,
        feed_local: Option<SyncSender<FrameRgb8>>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        mut source: S,
    ) -> Result<(), MediaError> {
        let logger = Logger::new("BIDIR-CAPTURE", "media_call.log");
        let frame_duration = Duration::from_secs_f64(1.0 / target_fps as f64);

        let mut next_frame_time = Instant::now();

        let stream_start = Instant::now();

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let frame = match source.next_frame() {
                Ok(f) => f,
                Err(_) => {
                    logger.error("Error capturando frame, intentando de nuevo...");
                    continue;
                }
            };

            let elapsed_micros = stream_start.elapsed().as_micros() as u64;
            let rtp_timestamp = ((elapsed_micros * 90) / 1000) as u32;

            if let Some(ref sender) = feed_local {
                sender.try_send(frame.clone()).ok();

                if let Ok(mut writer) = buffer.write() {
                    *writer = Some((frame, rtp_timestamp));
                }

                // Timing preciso sin busy-wait
                next_frame_time += frame_duration;
                let now = Instant::now();
                if next_frame_time > now {
                    sleep(next_frame_time - now);
                } else {
                    next_frame_time = now;
                }
            }
        }
    }

    pub(crate) fn encoding_loop<E: EncodeFrame>(
        buffer: Arc<RwLock<Option<(FrameRgb8, u32)>>>,
        sender: SyncSender<(EncodedFrame, u32)>,
        receiver: Receiver<()>,
        pli_receiver: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
        mut vid_encoder: E,
    ) -> Result<(), MediaError> {
        let logger = Logger::new("BIDIR-ENCODING", "media_call.log");
        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            // PLI requests
            if pli_receiver.try_recv().is_ok() {
                logger.info("PLI recibido, forzando keyframe");
                vid_encoder.force_intra_frame();
            }

            let (encoded, rtp_timestamp) = {
                let reader = buffer.read().map_err(|_| {
                    MediaError::CaptureError("no se pudo adquirir el frame".to_string())
                })?;

                match reader.as_ref() {
                    Some((frame, timestamp)) => {
                        let encoded = vid_encoder.encode(frame).map_err(|_| {
                            MediaError::EncodingError("fallo al encodear".to_string())
                        })?;
                        (encoded, *timestamp)
                    }
                    None => {
                        drop(reader);
                        continue;
                    }
                }
            };

            if sender.send((encoded, rtp_timestamp)).is_err() {
                logger.info("canal de envio cerrado, terminando");
                break Ok(());
            }

            if receiver.recv().is_err() {
                logger.info("canal de ready cerrado, terminando");
                break Ok(());
            }
        }
    }

    pub(crate) fn srtp_sending_loop(
        receiver: Receiver<(EncodedFrame, u32)>,
        sender: SyncSender<()>,
        socket_tx: Sender<Vec<u8>>,
        mut srtp_send: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
        local_ssrc: u32,
    ) -> Result<(), MediaError> {
        let mtu = load_usize_or_default("rtp", "mtu", 1400);
        let payload_type = load_u8_or_default("rtp", "payload_type", 96);

        let mut packetizer = H264RtpPacketizer::new(mtu, payload_type, local_ssrc);

        let logger = Logger::new("BIDIR-SENDING", "media_call.log");
        logger.info("Usando timestamps RTP del momento de captura (90kHz)");

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let (encoded_frame, rtp_timestamp) = match receiver.recv() {
                Ok(data) => data,
                Err(_) => {
                    logger.info("canal de frames cerrado, terminando");
                    break Ok(());
                }
            };

            Self::send_rtp_packets(
                &encoded_frame,
                rtp_timestamp,
                &mut packetizer,
                &mut srtp_send,
                &socket_tx,
                &stats_tracker,
            );

            sender.send(()).ok();
        }
    }

    pub(crate) fn video_receiving_loop(
        socket_rx: Receiver<BorrowedBuffer>,
        assembled_tx: SyncSender<(EncodedFrame, u32)>,
        mut srtp_recv: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let max_wait_ms = load_usize_or_default("media", "frame_max_wait_ms", 150) as u64;
        let max_frames = load_usize_or_default("media", "max_frames_buffered", 5);
        let max_gap = load_usize_or_default("media", "max_seq_gap", 50) as u16;

        let config = FrameAssemblerConfig {
            max_wait_time: Duration::from_millis(max_wait_ms),
            max_frames_buffered: max_frames,
            max_seq_gap: max_gap,
        };
        let mut assembler = RtpFrameAssembler::new(config);

        let logger = Logger::new("VIDEO-RECV", "media_call.log");
        let mut packets_processed = 0u64;
        let mut srtp_failures = 0u64;
        let mut decoder_send_failures = 0u64;

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info(&format!(
                    "shutdown - processed={} srtp_fails={} send_fails={}",
                    packets_processed, srtp_failures, decoder_send_failures
                ));
                break Ok(());
            }

            match socket_rx.recv() {
                Ok(buf) => {
                    packets_processed += 1;

                    // Desencriptar directamente (ya viene filtrado por demux)
                    let rtp_packet = match srtp_recv.unprotect(buf.get_data()) {
                        Ok(p) => p,
                        Err(e) => {
                            srtp_failures += 1;
                            logger.error(&format!("SRTP unprotect error: {:?}", e));
                            continue;
                        }
                    };

                    Self::track_received_packet(&rtp_packet, &stats_tracker);

                    if let Some((frame, ts)) = assembler.add_packet(&rtp_packet) {
                        // try_send en vez de send para no bloquear
                        if assembled_tx.try_send((frame, ts)).is_err() {
                            logger.error("Failed to send frame to decoder");
                            decoder_send_failures += 1;
                        }
                    }
                }
                Err(e) => {
                    logger.error(&format!("Channel recv error: {:?}", e));
                    break Ok(());
                }
            }
        }
    }

    pub(crate) fn audio_receiving_loop(
        socket_rx: Receiver<BorrowedBuffer>,
        audio_decoder_tx: Sender<Vec<u8>>,
        mut srtp_recv: SrtpContext,
        audio_stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let logger = Logger::new("AUDIO-RECV", "media_call.log");
        let mut packets_processed = 0u64;
        let mut last_log = Instant::now();

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info(&format!(
                    "shutdown - processed={} packets",
                    packets_processed
                ));
                break Ok(());
            }

            match socket_rx.recv() {
                Ok(buf) => {
                    packets_processed += 1;

                    let rtp_packet = match srtp_recv.unprotect(buf.get_data()) {
                        Ok(p) => p,
                        Err(_) => continue,
                    };

                    // Trackear paquete recibido para RTCP RR (audio)
                    Self::track_received_packet(&rtp_packet, &audio_stats_tracker);

                    if rtp_packet.len() > 12 {
                        let payload = rtp_packet[12..].to_vec();
                        let _ = audio_decoder_tx.send(payload);
                    }

                    if last_log.elapsed().as_secs() >= 5 {
                        logger.info(&format!(
                            "AUDIO RECV: processed={} packets",
                            packets_processed
                        ));
                        last_log = Instant::now();
                    }
                }
                Err(_) => {
                    break Ok(());
                }
            }
        }
    }

    /// loop de decodificacion - recibe frames codificados ensamblados y decodifica lo mas rapido posible
    pub(crate) fn decoding_loop<D: DecodeFrame>(
        receiver: Receiver<(EncodedFrame, u32)>,
        sender: SyncSender<(FrameRgb8, u32)>,
        rtcp_msg_tx: Sender<RtcpMessage>,
        shutdown_lock: Arc<RwLock<bool>>,
        mut vid_decoder: D,
    ) -> Result<(), MediaError> {
        let decode_errors_before_decoder_reset =
            load_usize_or_default("media", "decode_errors_before_decoder_reset", 3);
        let logger = Logger::new("BIDIR-DECODING", "media_call.log");
        let mut error_count = 0;

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let (encoded_frame, rtp_timestamp) = match receiver.recv() {
                Ok(data) => data,
                Err(_) => {
                    logger.info("canal assembler->decoder cerrado, terminando");
                    break Ok(());
                }
            };

            match vid_decoder.decode(&encoded_frame) {
                Ok(Some(frame)) => {
                    error_count = 0;
                    // Pasar frame con timestamp RTP para sincronizacion A/V
                    if sender.try_send((frame, rtp_timestamp)).is_err() {
                        logger.info("canal a jitter buffer lleno, descartando frame");
                    }
                }
                Ok(None) => {
                    continue;
                }
                Err(_) => {
                    let _ = rtcp_msg_tx.send(RtcpMessage::RequestPli);
                    error_count += 1;
                    if error_count >= decode_errors_before_decoder_reset {
                        let _ = vid_decoder.reset_decoder();
                        error_count = 0;
                    }
                }
            }
        }
    }

    pub(crate) fn jitter_display_loop(
        decoded_rx: Receiver<(FrameRgb8, u32)>,
        display_tx: SyncSender<FrameRgb8>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        initial_buffer_delay_ms: u64,
        avsync: SharedAVSync,
    ) -> Result<(), MediaError> {
        let frame_interval = Duration::from_secs_f64(1.0 / target_fps as f64);
        let mut buffer =
            FrameJitterBuffer::with_avsync(Duration::from_millis(initial_buffer_delay_ms), avsync);
        let no_frame_sleep_ms = load_int_or_default("media", "no_frame_sleep_ms", 5);

        let logger = Logger::new("BIDIR-JITTER-DISPLAY", "media_call.log");
        let mut next_display_time = Instant::now();

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            // vaciar todos los frames decodificados disponibles al jitter buffer
            while let Ok((frame, rtp_timestamp)) = decoded_rx.try_recv() {
                buffer.push_with_timestamp(frame, rtp_timestamp);
            }

            // esperar hasta el proximo tiempo de display
            let now = Instant::now();
            if next_display_time > now {
                sleep(next_display_time - now);
            }

            // intentar obtener un frame del jitter buffer (with sync)
            let (frame_opt, wait_ms) = buffer.pop_with_sync();

            // If sync says wait, sleep a bit and try again
            if let Some(ms) = wait_ms {
                sleep(Duration::from_millis(
                    ms.min(frame_interval.as_millis() as u64),
                ));
                continue;
            }

            if let Some(frame) = frame_opt {
                // enviar a display
                if display_tx.send(frame).is_err() {
                    logger.info("canal de display cerrado, terminando");
                    break Ok(());
                }
                // Only advance display time when we actually displayed a frame
                next_display_time += frame_interval;
            } else {
                // No frame available (buffering) - don't advance timing, just wait a bit
                sleep(Duration::from_millis(no_frame_sleep_ms));
            }
        }
    }

    /// Enviar BYE de despedida para video y audio
    fn send_shutdown_bye(
        socket_tx: &Sender<Vec<u8>>,
        local_ssrc: u32,
        local_audio_ssrc: u32,
        srtcp_send: &mut crate::rtp_tools::srtcp::SrtcpContext,
        srtcp_send_audio: &mut crate::rtp_tools::srtcp::SrtcpContext,
    ) {
        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        logger.info("shutdown, enviando BYE (video y audio)");
        Self::send_bye(socket_tx, local_ssrc, srtcp_send);
        Self::send_bye(socket_tx, local_audio_ssrc, srtcp_send_audio);
    }

    /// Enviar SR periodico para video y audio si corresponde
    fn send_periodic_sr(
        socket_tx: &Sender<Vec<u8>>,
        current_timestamp: u32,
        stats_trackers: (&Arc<Mutex<RtcpStatsTracker>>, &Arc<Mutex<RtcpStatsTracker>>),
        srtcp_send: &mut crate::rtp_tools::srtcp::SrtcpContext,
        srtcp_send_audio: &mut crate::rtp_tools::srtcp::SrtcpContext,
        last_sr_time: &mut Instant,
        sr_interval: Duration,
    ) {
        let (video_stats, audio_stats) = stats_trackers;
        if last_sr_time.elapsed() >= sr_interval {
            // Video SR
            Self::send_sr(socket_tx, current_timestamp, video_stats, srtcp_send);

            // Audio SR (inmediatamente después del video SR)
            Self::send_audio_sr(socket_tx, audio_stats, srtcp_send_audio);

            *last_sr_time = Instant::now();
        }
    }

    /// Log de estadisticas periodico para monitoreo
    fn log_periodic_stats(
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        last_stats_report: &mut Instant,
        stats_report_interval: Duration,
    ) {
        if last_stats_report.elapsed() >= stats_report_interval {
            Self::log_stats_report(stats_tracker);
            Self::log_audio_stats_report(audio_stats_tracker);
            *last_stats_report = Instant::now();
        }
    }

    /// handler RTCP unificado
    pub(crate) fn rtcp_handler_loop(
        ssrc_config: SsrcConfig,
        srtcp_contexts: SrtcpContexts,
        stats_trackers: RtcpStatsTrackers,
        rtcp_channels: RtcpChannels,
        avsync: SharedAVSync,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        // Desempaquetar DTOs para acceso mas facil
        let SsrcConfig {
            local_video: local_ssrc,
            remote_video: remote_ssrc,
            local_audio: local_audio_ssrc,
            remote_audio: remote_audio_ssrc,
        } = ssrc_config;
        let RtcpChannels {
            socket_tx,
            socket_rx,
            msg_rx: rtcp_msg_rx,
            pli_tx,
        } = rtcp_channels;
        let RtcpStatsTrackers {
            video: stats_tracker,
            audio: audio_stats_tracker,
        } = stats_trackers;
        let SrtcpContexts {
            send_video: mut srtcp_send,
            recv_video: mut srtcp_recv,
            send_audio: mut srtcp_send_audio,
            recv_audio: mut srtcp_recv_audio,
        } = srtcp_contexts;

        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        logger.info(&format!(
            "handler RTCP iniciado - local_video={:08X}, remote_video={:08X}, local_audio={:08X}, remote_audio={:08X}",
            local_ssrc, remote_ssrc, local_audio_ssrc, remote_audio_ssrc
        ));

        // Inicializar intervalos y estado
        let sr_interval =
            Duration::from_secs(load_usize_or_default("rtcp", "sr_interval_secs", 5) as u64);
        let stats_report_interval =
            Duration::from_secs(
                load_usize_or_default("rtcp", "stats_report_interval_secs", 10) as u64,
            );
        let rtcp_loop_sleep_ms = load_int_or_default("rtcp", "rtcp_loop_sleep_ms", 10);

        let mut last_sr_time = Instant::now();
        let mut last_stats_report = Instant::now();
        let mut current_timestamp: u32 = 0;
        let mut pending_pli = false;

        loop {
            if utils::check_shutdown(&shutdown_lock) {
                Self::send_shutdown_bye(
                    &socket_tx,
                    local_ssrc,
                    local_audio_ssrc,
                    &mut srtcp_send,
                    &mut srtcp_send_audio,
                );
                break Ok(());
            }

            // procesar mensajes internos
            Self::process_rtcp_messages(&rtcp_msg_rx, &mut pending_pli, &mut current_timestamp);

            // enviar PLI si fue solicitado (solo video)
            if pending_pli {
                Self::send_pli(&socket_tx, local_ssrc, remote_ssrc, &mut srtcp_send);
                pending_pli = false;
            }

            // enviar SR periodico con bloque RR
            Self::send_periodic_sr(
                &socket_tx,
                current_timestamp,
                (&stats_tracker, &audio_stats_tracker),
                &mut srtcp_send,
                &mut srtcp_send_audio,
                &mut last_sr_time,
                sr_interval,
            );

            // snapshot de estadisticas periodico para monitoreo
            Self::log_periodic_stats(
                &stats_tracker,
                &audio_stats_tracker,
                &mut last_stats_report,
                stats_report_interval,
            );

            // recibir y manejar paquetes RTCP entrantes
            let handler_ctx = RtcpHandlerContext {
                stats_tracker: &stats_tracker,
                audio_stats_tracker: &audio_stats_tracker,
                avsync: &avsync,
                remote_video_ssrc: remote_ssrc,
                remote_audio_ssrc,
                pli_tx: &pli_tx,
                local_ssrc,
                shutdown_lock: &shutdown_lock,
            };
            if Self::receive_and_handle_rtcp(
                &socket_rx,
                &mut srtcp_recv,
                &mut srtcp_recv_audio,
                &handler_ctx,
            ) {
                break Ok(());
            }

            sleep(Duration::from_millis(rtcp_loop_sleep_ms));
        }
    }
}
