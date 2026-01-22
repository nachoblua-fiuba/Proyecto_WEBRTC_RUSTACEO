use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{FrameRgb8, GenerateFrameRgb8};
use super::{decodedframeiterator, opencvsource};
use crate::rtp::opus_rtp_packetizer::OpusRtpPacketizer;
use crate::media_capture_n_encoding::audio_manager::AudioManager;
use crate::config::utils::{load_u8_or_default, load_u32_or_default, load_usize_or_default};
use crate::ice_stun::IceTransport;
use crate::logger::logger::Logger;
use crate::media_capture_n_encoding::frameassembly::{FrameAssemblerConfig, RtpFrameAssembler};
use crate::media_capture_n_encoding::framejitterbuffer::FrameJitterBuffer;
use crate::media_capture_n_encoding::utils::{BorrowedBuffer, ConcurrentBufferPool, MessageType, ReaderDemultiplexerThread, UdpSocketSender, demultiplexing_function};
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp::rtcp::{self, Rtcp};
use crate::rtp::rtcp_stats::{RtcpStats, RtcpStatsTracker};
use crate::rtp::srtcp::SrtcpContext;
use crate::rtp::srtp::SrtpContext;

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, sleep};

use super::decodedframeiterator::DecodeFrame;
use crate::media_capture_n_encoding::mediaerror::MediaError;
use std::net::UdpSocket;

use std::time::{Duration, Instant};

/// Claves SRTP: (send_key, send_salt, recv_key, recv_salt)
type SrtpKeys = ([u8; 16], [u8; 14], [u8; 16], [u8; 14]);

/// comunicacion entre threads para RTCP
#[derive(Debug)]
pub enum RtcpMessage {
    RequestPli,
    SentRtpPacket { timestamp: u32, payload_size: usize },
}

pub struct BidirectionalMediaPipeline {
    local_ssrc: u32,
    remote_ssrc: u32,
    shutdown_lock: Arc<RwLock<bool>>,
    srtp_send: Option<SrtpContext>,
    srtp_recv: Option<SrtpContext>,
    srtcp_send: Option<SrtcpContext>,
    srtcp_recv: Option<SrtcpContext>,
    stats_sender: Option<Sender<RtcpStats>>,
    local_audio_ssrc: u32,
    remote_audio_ssrc: u32,
}

// video pipeline bidireccional
impl BidirectionalMediaPipeline {
    pub fn new(
        local_ssrc: u32,
        remote_ssrc: u32,
        local_audio_ssrc: u32,   
        remote_audio_ssrc: u32,  
        shutdown_lock: Arc<RwLock<bool>>,
        stats_sender: Option<Sender<RtcpStats>>,
    ) -> Self {
        Self {
            local_ssrc,
            remote_ssrc,
            local_audio_ssrc,    
            remote_audio_ssrc,   
            shutdown_lock,
            srtp_send: None,
            srtp_recv: None,
            srtcp_send: None,
            srtcp_recv: None,
            stats_sender,
        }
    }

    pub fn initialize_srtp(
        &mut self,
        dtls_keying_material: &[u8],
        i_am_client: bool,
    ) -> Result<(), MediaError> {
        if dtls_keying_material.len() != 60 {
            return Err(MediaError::CryptoError(
                "DTLS keying material debe ser 60 bytes".to_string(),
            ));
        }

        let logger = Logger::new("SRTP-INIT-BIDIR", "media_call.log");
        logger.info("inicializando SRTP/SRTCP desde DTLS keying material");

        let (send_key, send_salt, recv_key, recv_salt) =
            Self::extract_srtp_keys(dtls_keying_material, i_am_client)?;

        self.srtp_send = Some(SrtpContext::new(send_key, send_salt, self.local_ssrc));
        self.srtp_recv = Some(SrtpContext::new(recv_key, recv_salt, self.remote_ssrc));
        self.srtcp_send = Some(SrtcpContext::new(send_key, send_salt, self.local_ssrc));
        self.srtcp_recv = Some(SrtcpContext::new(recv_key, recv_salt, self.remote_ssrc));

        logger.info("SRTP/SRTCP inicializado con exito");
        Ok(())
    }

    /// extrae claves SRTP y sales del DTLS keying material
    fn extract_srtp_keys(
        keying_material: &[u8],
        i_am_client: bool,
    ) -> Result<SrtpKeys, MediaError> {
        let client_key: [u8; 16] = keying_material[0..16]
            .try_into()
            .map_err(|_| MediaError::CryptoError("fallo al extraer client key".to_string()))?;
        let server_key: [u8; 16] = keying_material[16..32]
            .try_into()
            .map_err(|_| MediaError::CryptoError("fallo al extraer server key".to_string()))?;
        let client_salt: [u8; 14] = keying_material[32..46]
            .try_into()
            .map_err(|_| MediaError::CryptoError("fallo al extraer client salt".to_string()))?;
        let server_salt: [u8; 14] = keying_material[46..60]
            .try_into()
            .map_err(|_| MediaError::CryptoError("fallo al extraer server salt".to_string()))?;

        if i_am_client {
            Ok((client_key, client_salt, server_key, server_salt))
        } else {
            Ok((server_key, server_salt, client_key, client_salt))
        }
    }

    pub fn shutdown(&self) {
        if let Ok(mut lock) = self.shutdown_lock.write() {
            *lock = true;
            let logger = Logger::new("SHUTDOWN-BIDIR", "media_call.log");
            logger.info("shutdown lock activado para todas las threads");
        }
    }

    pub fn start(
        &mut self,
        rtp_send_transport: IceTransport,
        rtp_recv_transport: IceTransport,
        rtcp_transport: IceTransport,
        feed_local: Option<SyncSender<FrameRgb8>>,
        feed_remote: SyncSender<FrameRgb8>,
    ) -> Result<(), MediaError> {
        if self.srtp_send.is_none()
            || self.srtp_recv.is_none()
            || self.srtcp_send.is_none()
            || self.srtcp_recv.is_none()
        {
            return Err(MediaError::CryptoError(
                "SRTP no inicializado. Llamar a initialize_srtp() primero".to_string(),
            ));
        }

        let remote_rtp_addr = *rtp_send_transport.remote_addr();
        let remote_rtcp_addr = *rtcp_transport.remote_addr();

        // clonar sockets
        let rtp_send_socket = rtp_send_transport
            .socket()
            .try_clone()
            .map_err(|_| MediaError::CloningError("fallo al clonar socket RTP send".to_string()))?;
        let rtp_recv_socket = rtp_recv_transport
            .socket()
            .try_clone()
            .map_err(|_| MediaError::CloningError("fallo al clonar socket RTP recv".to_string()))?;
        let rtcp_send_socket = rtcp_transport
            .socket()
            .try_clone()
            .map_err(|_| MediaError::CloningError("fallo al clonar socket RTCP".to_string()))?;
        let rtcp_recv_socket = rtcp_transport.socket().try_clone().map_err(|_| {
            MediaError::CloningError("fallo al clonar socket RTCP para recv".to_string())
        })?;

        // take contextos SRTP
        let srtp_send = self.srtp_send.take().unwrap();
        let srtp_recv = self.srtp_recv.take().unwrap();
        let srtcp_send = self.srtcp_send.take().unwrap();
        let srtcp_recv = self.srtcp_recv.take().unwrap();

        // tracker de stats compartido
        let stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            self.local_ssrc,
            self.remote_ssrc,
            self.stats_sender.clone(),
        )));

        // (TEMPORAL) CREAMOS LA THREAD RECEPTORA Y DEMULTIPLEXADORA AQUI
        let (rtp_tx,rtp_rx) = mpsc::channel::<BorrowedBuffer>();
        let (rtcp_tx,rtcp_rx) = mpsc::channel::<BorrowedBuffer>();
        let map = std::collections::HashMap::from([
            (MessageType::SRTP(self.remote_ssrc), rtp_tx),
            (MessageType::SRTCP(self.remote_ssrc), rtcp_tx),
        ]);
        let buffer_pool = ConcurrentBufferPool::new(2048, 1000);
        let _demux_thread = ReaderDemultiplexerThread::new(
            buffer_pool,
            map,
            demultiplexing_function,
            rtp_recv_socket,);
        //

        //(TEMPORAL) CREAMOS LA THREAD ENVIADORA Y MULTIPLEXADORA AQUI
        #[allow(unused_variables)]
        let mux_thread = UdpSocketSender::new(
            rtp_send_socket,
            remote_rtp_addr,
        );

        let rtp_send_tx = mux_thread.request_sender();
        let rtcp_send_tx = mux_thread.request_sender();
        //


        // channels - SEND PATH: capture -> encode -> send
        let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
        let (encoded_tx, encoded_rx) = mpsc::sync_channel(0);
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);

        // channels - RECEIVE PATH: network -> assemble -> decode -> jitter buffer -> display
        let (assembled_tx, assembled_rx) = mpsc::sync_channel(10);
        let (decoded_tx, decoded_rx) = mpsc::sync_channel(5);
        let (audio_dec_tx, audio_dec_rx) = mpsc::channel::<Vec<u8>>();

        let (pli_tx, pli_rx) = mpsc::channel::<()>();
        let (rtcp_msg_tx, rtcp_msg_rx) = mpsc::channel::<RtcpMessage>();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        let local_ssrc = self.local_ssrc;
        let remote_ssrc = self.remote_ssrc;

        // spawn de todas las threads
        let capture_handle = Self::spawn_capture_thread(
            Arc::clone(&buffer),
            feed_local,
            Arc::clone(&shutdown_lock),
        )?;

        let encoding_handle = Self::spawn_encoding_thread(
            Arc::clone(&buffer),
            encoded_tx,
            ready_rx,
            pli_rx,
            Arc::clone(&shutdown_lock),
        )?;

        let sending_handle = Self::spawn_sending_thread(
            encoded_rx,
            ready_tx,
            rtp_send_tx,
            srtp_send,
            Arc::clone(&stats_tracker),
            Arc::clone(&shutdown_lock),
            local_ssrc,
        )?;

        let receiving_handle = Self::spawn_receiving_thread(
            rtp_rx,
            assembled_tx,
            audio_dec_tx,
            srtp_recv,
            Arc::clone(&stats_tracker),
            Arc::clone(&shutdown_lock),
        )?;

        let decoding_handle = Self::spawn_decoding_thread(
            assembled_rx,
            decoded_tx,
            rtcp_msg_tx.clone(),
            Arc::clone(&shutdown_lock),
        )?;

        let target_fps = load_u32_or_default("media", "target_fps", 60);
        let initial_buffer_delay_ms =
            load_usize_or_default("media", "initial_buffer_delay_ms", 100) as u64;

        let jitter_handle = Self::spawn_jitter_display_thread(
            decoded_rx,
            feed_remote,
            Arc::clone(&shutdown_lock),
            target_fps,
            initial_buffer_delay_ms,
        )?;

        let rtcp_handle = Self::spawn_rtcp_thread(
            rtcp_send_tx,
            rtcp_rx,
            remote_rtcp_addr,
            local_ssrc,
            remote_ssrc,
            srtcp_send,
            srtcp_recv,
            Arc::clone(&stats_tracker),
            rtcp_msg_rx,
            pli_tx,
            shutdown_lock,
        )?;

        // 1. Inicializar Audio Manager
        let audio_manager = Arc::new(crate::media_capture_n_encoding::audio_manager::AudioManager::new().unwrap());

        // 2. Canal para enviar Opus desde Capture Audio -> Hilo de Envío
        let (audio_opus_tx, audio_opus_rx) = std::sync::mpsc::sync_channel(50);

        // 3. Iniciar Captura (Microfono)
        let _input_stream = audio_manager.start_capture(audio_opus_tx).unwrap();

        // 4. Iniciar Playback (Parlantes) y obtener canal para enviarle PCM
        let (_output_stream, audio_pcm_tx) = audio_manager.start_playback().unwrap();

        capture_handle.join().ok();
        encoding_handle.join().ok();
        sending_handle.join().ok();
        receiving_handle.join().ok();
        decoding_handle.join().ok();
        jitter_handle.join().ok();
        rtcp_handle.join().ok();

        Ok(())
    }

    fn spawn_capture_thread(
        buffer: Arc<RwLock<Option<FrameRgb8>>>,
        feed_local: Option<SyncSender<FrameRgb8>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-capture".to_string())
            .spawn(move || {
                Self::run_with_error_logging("CAPTURE", shutdown_for_wrapper, || {
                    Self::capture_loop(buffer, feed_local, shutdown_lock)
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de captura".to_string()))
    }

    fn spawn_encoding_thread(
        buffer: Arc<RwLock<Option<FrameRgb8>>>,
        encoded_tx: SyncSender<EncodedFrame>,
        ready_rx: Receiver<()>,
        pli_rx: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-encoding".to_string())
            .spawn(move || {
                Self::run_with_error_logging("ENCODING", shutdown_for_wrapper, || {
                    Self::encoding_loop(buffer, encoded_tx, ready_rx, pli_rx, shutdown_lock)
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de encoding".to_string()))
    }

    fn spawn_sending_thread(
        encoded_rx: Receiver<EncodedFrame>,
        ready_tx: SyncSender<()>,
        socket_tx: Sender<Vec<u8>>,
        srtp_send: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
        local_ssrc: u32,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-sending".to_string())
            .spawn(move || {
                Self::run_with_error_logging("SENDING", shutdown_for_wrapper, || {
                    Self::srtp_sending_loop(
                        encoded_rx,
                        ready_tx,
                        socket_tx,
                        srtp_send,
                        stats_tracker,
                        shutdown_lock,
                        local_ssrc,
                    )
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de sending".to_string()))
    }

    fn spawn_receiving_thread(
        socket_rx: Receiver<BorrowedBuffer>,
        assembled_tx: SyncSender<(EncodedFrame, u32)>,
        audio_decoder_tx: Sender<Vec<u8>>,
        srtp_recv: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-receiving".to_string())
            .spawn(move || {
                Self::run_with_error_logging("RECEIVING", shutdown_for_wrapper, || {
                    Self::srtp_receiving_loop(
                        socket_rx,
                        assembled_tx,
                        audio_decoder_tx,
                        srtp_recv,
                        stats_tracker,
                        shutdown_lock,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de receiving".to_string())
            })
    }

    fn spawn_decoding_thread(
        assembled_rx: Receiver<(EncodedFrame, u32)>,
        decoded_tx: SyncSender<FrameRgb8>,
        rtcp_msg_tx: Sender<RtcpMessage>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-decoding".to_string())
            .spawn(move || {
                Self::run_with_error_logging("DECODING", shutdown_for_wrapper, || {
                    Self::decoding_loop(assembled_rx, decoded_tx, rtcp_msg_tx, shutdown_lock)
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de decoding".to_string()))
    }

    fn spawn_jitter_display_thread(
        decoded_rx: Receiver<FrameRgb8>,
        feed_remote: SyncSender<FrameRgb8>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        initial_buffer_delay_ms: u64,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-jitter-display".to_string())
            .spawn(move || {
                Self::run_with_error_logging("JITTER-DISPLAY", shutdown_for_wrapper, || {
                    Self::jitter_display_loop(
                        decoded_rx,
                        feed_remote,
                        shutdown_lock,
                        target_fps,
                        initial_buffer_delay_ms,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de jitter/display".to_string())
            })
    }

    fn spawn_rtcp_thread(
        socket_tx: Sender<Vec<u8>>,
        socket_rx: Receiver<BorrowedBuffer>,
        remote_addr: SocketAddr,
        local_ssrc: u32,
        remote_ssrc: u32,
        srtcp_send: SrtcpContext,
        srtcp_recv: SrtcpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        rtcp_msg_rx: Receiver<RtcpMessage>,
        pli_tx: Sender<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-rtcp".to_string())
            .spawn(move || {
                Self::run_with_error_logging("RTCP", shutdown_for_wrapper, || {
                    Self::rtcp_handler_loop(
                        socket_tx,
                        socket_rx,
                        remote_addr,
                        local_ssrc,
                        remote_ssrc,
                        srtcp_send,
                        srtcp_recv,
                        stats_tracker,
                        rtcp_msg_rx,
                        pli_tx,
                        shutdown_lock,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de RTCP handler".to_string())
            })
    }

    fn capture_loop(
        buffer: Arc<RwLock<Option<FrameRgb8>>>,
        feed_local: Option<SyncSender<FrameRgb8>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let camera_index = load_usize_or_default("media", "camera_index", 0) as i32;
        let mut source = opencvsource::OpencvSource::new(camera_index)
            .map_err(|_| MediaError::CaptureError("no se pudo abrir la camara".to_string()))?;

        loop {
            if Self::check_shutdown(&shutdown_lock) {
                let logger = Logger::new("BIDIR-CAPTURE", "media_call.log");
                logger.info("Shutdown");
                break Ok(());
            }

            let nuevo_frame = source.next_frame().map_err(|_| {
                MediaError::CaptureError("no se pudo conseguir un nuevo frame".to_string())
            })?;

            if let Some(ref sender) = feed_local {
                sender.send(nuevo_frame.clone()).ok();
            }

            if let Ok(mut writer) = buffer.write() {
                *writer = Some(nuevo_frame);
            }
        }
    }

    fn encoding_loop(
        buffer: Arc<RwLock<Option<FrameRgb8>>>,
        sender: SyncSender<EncodedFrame>,
        receiver: Receiver<()>,
        pli_receiver: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut encoder = H264Encoder::new()
            .map_err(|_| MediaError::EncodingError("no se pudo crear el encoder".to_string()))?;

        let logger = Logger::new("BIDIR-ENCODING", "media_call.log");
        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            // PLI requests
            if pli_receiver.try_recv().is_ok() {
                logger.info("PLI recibido, forzando keyframe");
                encoder.force_intra_frame();
            }

            let encoded = {
                let reader = buffer.read().map_err(|_| {
                    MediaError::CaptureError("no se pudo adquirir el frame".to_string())
                })?;

                match reader.as_ref() {
                    Some(frame) => encoder
                        .encode(frame)
                        .map_err(|_| MediaError::EncodingError("fallo al encodear".to_string()))?,
                    None => {
                        drop(reader);
                        continue;
                    }
                }
            };

            if sender.send(encoded).is_err() {
                logger.info("canal de envio cerrado, terminando");
                break Ok(());
            }

            if receiver.recv().is_err() {
                logger.info("canal de ready cerrado, terminando");
                break Ok(());
            }
        }
    }

    fn srtp_sending_loop(
        receiver: Receiver<EncodedFrame>,
        sender: SyncSender<()>,
        socket_tx: Sender<Vec<u8>>,
        mut srtp_send: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
        local_ssrc: u32,
    ) -> Result<(), MediaError> {
        let mtu = load_usize_or_default("rtp", "mtu", 1400);
        let payload_type = load_u8_or_default("rtp", "payload_type", 96);
        let timestamp_increment = load_u32_or_default("rtp", "timestamp_increment", 3000);

        let mut packetizer = H264RtpPacketizer::new(mtu, payload_type, local_ssrc);
        let mut timestamp: u32 = 0;

        let logger = Logger::new("BIDIR-SENDING", "media_call.log");
        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let encoded_frame = match receiver.recv() {
                Ok(frame) => frame,
                Err(_) => {
                    logger.info("canal de frames cerrado, terminando");
                    break Ok(());
                }
            };

            Self::send_rtp_packets(
                &encoded_frame,
                timestamp,
                &mut packetizer,
                &mut srtp_send,
                &socket_tx,
                &stats_tracker,
            );

            timestamp = timestamp.wrapping_add(timestamp_increment);

            sender.send(()).ok();
        }
    }

    /// paquetizar y enviar un frame codificado como paquetes RTP
    fn send_rtp_packets(
        encoded_frame: &EncodedFrame,
        timestamp: u32,
        packetizer: &mut H264RtpPacketizer,
        srtp_send: &mut SrtpContext,
        socket_tx: &Sender<Vec<u8>>,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
    ) {
        let rtp_packets = packetizer.packetize(&encoded_frame.data, timestamp);

        for rtp_packet in &rtp_packets {
            let packet_size = rtp_packet.len();

            match srtp_send.protect(rtp_packet) {
                Ok(srtp_packet) => {
                    socket_tx.send(srtp_packet).ok();

                    if let Ok(mut tracker) = stats_tracker.lock() {
                        tracker.record_sent_packet(timestamp, packet_size);
                    }
                }
                Err(e) => {
                    let logger = Logger::new("BIDIR-SENDING", "media_call.log");
                    logger.error(&format!("fallo al proteger paquete: {:?}", e));
                }
            }
        }
    }

    fn srtp_receiving_loop(
        socket_rx: Receiver<BorrowedBuffer>,
        sender: SyncSender<(EncodedFrame, u32)>,
        audio_decoder_tx: Sender<Vec<u8>>,                   // NUEVO: Canal hacia decoder audio
        mut srtp_recv: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let max_wait_ms = load_usize_or_default("media", "frame_max_wait_ms", 150) as u64;
        let max_frames = load_usize_or_default("media", "max_frames_buffered", 5);
        let max_gap = load_usize_or_default("media", "max_seq_gap", 50) as u16;
        let socket_timeout = load_usize_or_default("media", "socket_read_timeout_ms", 5000) as u64;
        let recv_buffer_size = load_usize_or_default("rtp", "recv_buffer_size", 2000);

        let config = FrameAssemblerConfig {
            max_wait_time: Duration::from_millis(max_wait_ms),
            max_frames_buffered: max_frames,
            max_seq_gap: max_gap,
        };
        let mut assembler = RtpFrameAssembler::new(config);


        let logger = Logger::new("BIDIR-RECEIVING", "media_call.log");
        let mut packets_processed = 0u64;
        let mut srtp_failures = 0u64;
        let mut decoder_send_failures = 0u64;
        let mut last_log = Instant::now();

        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info(&format!("shutdown - processed={} srtp_fails={} send_fails={}", 
                    packets_processed, srtp_failures, decoder_send_failures));
                break Ok(());
            }
            match socket_rx.recv() {
                Ok(buf) => {
                    packets_processed += 1;
                    let rtp_packet = match srtp_recv.unprotect(buf.get_data()) {
                        Ok(packet) => packet,
                        Err(e) => {
                            srtp_failures += 1;
                            if srtp_failures % 100 == 0 {
                                logger.error(&format!("SRTP unprotect failed {} times! Last error: {:?}", srtp_failures, e));
                            }
                            continue;
                        }
                    };
                    if let Some(header) = crate::rtp::rtp::RtpHeader::from_bytes(&rtp_packet) {
                        match header.payload_type {
                            96 => { 
                                // ES VIDEO -> Al assembler existente
                                if let Some((frame, ts)) = assembler.add_packet(&rtp_packet) {
                                    sender.send((frame, ts)).ok();
                                }
                            },
                            111 => {
                                // ES AUDIO -> Al hilo de decodificación de audio
                                // Extraer payload (header son 12 bytes minimo)
                                let payload = rtp_packet[12..].to_vec(); // Simplificado, usar header.len() real
                                audio_decoder_tx.send(payload).ok();
                            },
                            _ => { /* Descartar o loguear desconocido */ }
                        }
                    }

                    Self::track_received_packet(&rtp_packet, &stats_tracker);

                    if let Some((frame, ts)) = assembler.add_packet(&rtp_packet) && sender.send((frame, ts)).is_err(){
                        decoder_send_failures += 1;
                        if decoder_send_failures % 10 == 0 {
                            logger.error(&format!("Decoder channel send failed {} times!", decoder_send_failures));
                        }
                    }
                    
                    // Log stats every 5 seconds
                    if last_log.elapsed().as_secs() >= 5 {
                        logger.info(&format!("RTP RECV: processed={} srtp_fails={} decoder_send_fails={}", 
                            packets_processed, srtp_failures, decoder_send_failures));
                        last_log = Instant::now();
                    }
                }
                Err(e) => {
                    logger.error(&format!("Channel recv error: {:?}", e));
                    continue;
                }
            }
        }
    }

    /// parsear header RTP y trackear paquete recibido para las stats RTCP
    fn track_received_packet(rtp_packet: &[u8], stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
        if rtp_packet.len() < 12 {
            return;
        }

        let seq = u16::from_be_bytes([rtp_packet[2], rtp_packet[3]]);
        let timestamp =
            u32::from_be_bytes([rtp_packet[4], rtp_packet[5], rtp_packet[6], rtp_packet[7]]);

        if let Ok(mut tracker) = stats_tracker.lock() {
            tracker.record_received_packet(seq, timestamp);
        }
    }

    /// loop de decodificacion - recibe frames codificados ensamblados y decodifica lo mas rapido posible
    fn decoding_loop(
        receiver: Receiver<(EncodedFrame, u32)>,
        sender: SyncSender<FrameRgb8>,
        rtcp_msg_tx: Sender<RtcpMessage>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut decoder = decodedframeiterator::H264Decoder::new()
            .map_err(|_| MediaError::DecodingError("no se pudo crear el decoder".to_string()))?;

        let decode_errors_before_decoder_reset =
            load_usize_or_default("media", "decode_errors_before_decoder_reset", 3);
        let logger = Logger::new("BIDIR-DECODING", "media_call.log");
        let mut error_count = 0;

        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let (encoded_frame, _timestamp) = match receiver.recv() {
                Ok(data) => data,
                Err(_) => {
                    logger.info("canal assembler->decoder cerrado, terminando");
                    break Ok(());
                }
            };

            match decoder.decode(&encoded_frame) {
                Ok(Some(frame)) => {
                    error_count = 0;
                    if sender.try_send(frame).is_err() {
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
                        let _ = decoder.reset_decoder();
                        error_count = 0;
                    }
                }
            }
        }
    }

    fn jitter_display_loop(
        decoded_rx: Receiver<FrameRgb8>,
        display_tx: SyncSender<FrameRgb8>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        initial_buffer_delay_ms: u64,
    ) -> Result<(), MediaError> {
        let frame_interval = Duration::from_secs_f64(1.0 / target_fps as f64);
        let mut buffer = FrameJitterBuffer::new(Duration::from_millis(initial_buffer_delay_ms));

        let logger = Logger::new("BIDIR-JITTER-DISPLAY", "media_call.log");
        let mut next_display_time = Instant::now();

        loop {

            println!("JITTER DISPLAY LOOP ITERATION");
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            // vaciar todos los frames decodificados disponibles al jitter buffer
            while let Ok(frame) = decoded_rx.try_recv() {
                buffer.push(frame);
                println!("JITTER DISPLAY LOOP: frame agregado al buffer");
            }

            // esperar hasta el proximo tiempo de display
            let now = Instant::now();
            if next_display_time > now {
                sleep(next_display_time - now);
                println!("JITTER DISPLAY LOOP: slept until next display time");
            }

            // intentar obtener un frame del jitter buffer
            if let Some(frame) = buffer.pop() {
                println!("JITTER DISPLAY LOOP: frame obtenido del buffer");
                // enviar a display
                if display_tx.send(frame).is_err() {
                    logger.info("canal de display cerrado, terminando");
                    break Ok(());
                }
            }

            next_display_time += frame_interval;
            println!("JITTER DISPLAY LOOP: next display time updated {:?}", next_display_time);
        }
    }

    /// handler RTCP unificado: envia SR con bloques RR periodicamente, recibe SR/RR, maneja solicitudes PLI y envio/recepcion de BYEs
    fn rtcp_handler_loop(
        socket_tx: Sender<Vec<u8>>,
        socket_rx: Receiver<BorrowedBuffer>,
        remote_rtcp_addr: SocketAddr,
        local_ssrc: u32,
        remote_ssrc: u32,
        mut srtcp_send: SrtcpContext,
        mut srtcp_recv: SrtcpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        rtcp_msg_rx: Receiver<RtcpMessage>,
        pli_tx: Sender<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        logger.info("handler RTCP iniciado para SR/RR bidireccional");

        let rtcp_read_timeout_ms =
            load_usize_or_default("rtcp", "rtcp_read_timeout_ms", 100) as u64;
        let sr_interval_secs = load_usize_or_default("rtcp", "sr_interval_secs", 5) as u64;
        let stats_report_interval_secs =
            load_usize_or_default("rtcp", "stats_report_interval_secs", 10) as u64;

        // recv_socket
        //     .set_read_timeout(Some(Duration::from_millis(rtcp_read_timeout_ms)))
        //     .ok();

        let mut last_sr_time = Instant::now();
        let mut last_stats_report = Instant::now();
        let sr_interval = Duration::from_secs(sr_interval_secs);
        let stats_report_interval = Duration::from_secs(stats_report_interval_secs);
        let mut current_timestamp: u32 = 0;
        let mut pending_pli = false;

        let rtcp_buffer_size = load_usize_or_default("rtcp", "rtcp_recv_buffer_size", 1500);
        let mut rtcp_buffer = vec![0u8; rtcp_buffer_size];

        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("shutdown, enviando BYE");
                Self::send_bye(&socket_tx, remote_rtcp_addr, local_ssrc, &mut srtcp_send);
                break Ok(());
            }

            // procesar mensajes internos
            Self::process_rtcp_messages(&rtcp_msg_rx, &mut pending_pli, &mut current_timestamp);

            // enviar PLI si fue solicitado
            if pending_pli {
                Self::send_pli(
                    &socket_tx,
                    remote_rtcp_addr,
                    local_ssrc,
                    remote_ssrc,
                    &mut srtcp_send,
                );
                pending_pli = false;
            }

            // enviar SR periodico con bloque RR
            if last_sr_time.elapsed() >= sr_interval {
                Self::send_sr(
                    &socket_tx,
                    remote_rtcp_addr,
                    current_timestamp,
                    &stats_tracker,
                    &mut srtcp_send,
                );
                last_sr_time = Instant::now();
            }

            // snapshot de estadisticas periodico para monitoreo
            if last_stats_report.elapsed() >= stats_report_interval {
                Self::log_stats_report(&stats_tracker);
                last_stats_report = Instant::now();
            }

            // recibir y manejar paquetes RTCP entrantes
            if Self::receive_and_handle_rtcp(
                &socket_rx,
                &mut srtcp_recv,
                &stats_tracker,
                &pli_tx,
                local_ssrc,
                &shutdown_lock,
                &mut rtcp_buffer,
            ) {
                break Ok(());
            }

            // pequeño delay para evitar busy-waiting y permitir procesamiento de mensajes internos
            sleep(Duration::from_millis(10));
        }
    }

    /// procesar mensajes RTCP internos de otros threads
    fn process_rtcp_messages(
        rtcp_msg_rx: &Receiver<RtcpMessage>,
        pending_pli: &mut bool,
        current_timestamp: &mut u32,
    ) {
        while let Ok(msg) = rtcp_msg_rx.try_recv() {
            match msg {
                RtcpMessage::RequestPli => *pending_pli = true,
                RtcpMessage::SentRtpPacket { timestamp, .. } => *current_timestamp = timestamp,
            }
        }
    }

    /// enviar paquete PLI (Picture Loss Indication)
    fn send_pli(
        socket_tx: &Sender<Vec<u8>>,
        remote_addr: SocketAddr,
        local_ssrc: u32,
        remote_ssrc: u32,
        srtcp_send: &mut SrtcpContext,
    ) {
        let pli = Rtcp::nuevo_pli(local_ssrc, remote_ssrc);
        if let Ok(srtcp_bytes) = srtcp_send.protect(&pli.a_bytes()) && socket_tx.send(srtcp_bytes).is_ok(){
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("PLI enviado a {:08X}", remote_ssrc));
        }
    }

    /// enviar SR (Sender Report) con bloque RR
    fn send_sr(
        socket_tx: &Sender<Vec<u8>>,
        remote_addr: SocketAddr,
        current_timestamp: u32,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        srtcp_send: &mut SrtcpContext,
    ) {
        if let Ok(mut tracker) = stats_tracker.lock() {
            let sr = tracker.generate_sr(current_timestamp);

            if let Ok(srtcp_bytes) = srtcp_send.protect(&sr.a_bytes()) && socket_tx.send(srtcp_bytes).is_ok() && let Some(ref si) = sr.sender_info{
                let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                logger.info(&format!(
                    "SR enviado: {} paquetes enviados, {} octetos | RR: recibidos={}, perdidos={}, jitter={}",
                    si.packet_count,
                    si.octet_count,
                    tracker.receiver_stats.packets_received,
                    tracker.receiver_stats.cumulative_lost(),
                    tracker.receiver_stats.jitter as u32
                ));
            }
        }
    }

    /// enviar paquete BYE
    fn send_bye(
        socket_tx: &Sender<Vec<u8>>,
        remote_addr: SocketAddr,
        local_ssrc: u32,
        srtcp_send: &mut SrtcpContext,
    ) {
        let bye = Rtcp::nuevo_bye(local_ssrc, Some("conexion cerrada".to_string()));
        if let Ok(srtcp_bytes) = srtcp_send.protect(&bye.a_bytes()) {
            let _ = socket_tx.send(srtcp_bytes);
        }
    }

    /// loguear reporte de estadisticas
    fn log_stats_report(stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
        if let Ok(tracker) = stats_tracker.lock() {
            let stats = tracker.snapshot_and_report();
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("reporte de estadisticas:\n{}", stats));
        }
    }

    /// recibir y manejar paquetes RTCP entrantes. Retorna true si debe terminar el loop (BYE recibido)
    fn receive_and_handle_rtcp(
        socket_rx: &Receiver<BorrowedBuffer>,
        srtcp_recv: &mut SrtcpContext,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        pli_tx: &Sender<()>,
        local_ssrc: u32,
        shutdown_lock: &Arc<RwLock<bool>>,
        buf: &mut [u8],
    ) -> bool {
        match socket_rx.try_recv() {
            Ok(buf) => {
                let rtcp_bytes = match srtcp_recv.unprotect(buf.get_data()) {
                    Ok(b) => b,
                    Err(_) => return false,
                };

                match Rtcp::desde_bytes(&rtcp_bytes) {
                    Ok(rtcp) => Self::handle_rtcp_packet(
                        &rtcp,
                        stats_tracker,
                        pli_tx,
                        local_ssrc,
                        shutdown_lock,
                    ),
                    Err(e) => {
                        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                        logger.error(&format!("fallo al parsear RTCP: {}", e));
                        false
                    }
                }
            }
            Err(TryRecvError::Empty) => {
                // no hay datos disponibles, es normal
                false
            }
            Err(TryRecvError::Disconnected) => {
                let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                logger.error("canal RTCP desconectado");
                true // terminar el loop
            }
        }
    }

    /// manejar un paquete RTCP individual. Retorna true si se recibio BYE
    fn handle_rtcp_packet(
        rtcp: &Rtcp,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        pli_tx: &Sender<()>,
        local_ssrc: u32,
        shutdown_lock: &Arc<RwLock<bool>>,
    ) -> bool {
        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        if rtcp.es_sr() {
            logger.info(&format!("SR recibido de"));
            if let Ok(mut tracker) = stats_tracker.lock() {
                tracker.process_incoming_sr(rtcp);
            }
        } else if rtcp.es_rr() {
            logger.info(&format!("RR recibido de"));
            if let Ok(mut tracker) = stats_tracker.lock() {
                tracker.process_incoming_rr(rtcp);
            }
        } else if rtcp.es_pli() {
            if let Some(ssrc_media) = rtcp.ssrc_media && ssrc_media == local_ssrc{
                logger.info("PLI recibido para nuestro stream");
                let _ = pli_tx.send(());
            }
        } else if rtcp.es_bye() {
            logger.info(&format!("BYE recibido"));
            Self::trigger_shutdown(shutdown_lock);
            return true;
        }
        false
    }

    pub fn get_shutdown_lock(&self) -> Arc<RwLock<bool>> {
        Arc::clone(&self.shutdown_lock)
    }

    /// verificar si se ha senalado shutdown
    fn check_shutdown(shutdown_lock: &Arc<RwLock<bool>>) -> bool {
        shutdown_lock.read().map(|lock| *lock).unwrap_or(false)
    }

    /// disparar senal de shutdown
    fn trigger_shutdown(shutdown_lock: &Arc<RwLock<bool>>) {
        if let Ok(mut lock) = shutdown_lock.write() {
            *lock = true;
        }
    }

    /// wrapper para ejecutar loops con logging de errores
    fn run_with_error_logging<F>(thread_name: &str, shutdown_lock: Arc<RwLock<bool>>, loop_fn: F)
    where
        F: FnOnce() -> Result<(), MediaError>,
    {
        let logger = Logger::new(&format!("BIDIR-{}", thread_name), "media_call.log");
        match loop_fn() {
            Ok(()) => {
                logger.info("thread terminada correctamente");
            }
            Err(e) => {
                logger.error(&format!("thread terminada con error: {:?}", e));
            }
        }
        Self::trigger_shutdown(&shutdown_lock);
    }

    fn spawn_audio_sending_thread(
        opus_rx: Receiver<Vec<u8>>,
        socket: UdpSocket,
        remote_addr: SocketAddr,
        mut srtp_context: SrtpContext, // Necesitas un contexto SRTP separado para audio o compartirlo con Mutex
        ssrc: u32
    ) {
        let mut packetizer = OpusRtpPacketizer::new(111, ssrc);
        
        thread::spawn(move || {
            while let Ok(opus_frame) = opus_rx.recv() {
                let rtp_packet = packetizer.packetize(&opus_frame);
                
                // Encriptar
                if let Ok(protected) = srtp_context.protect(&rtp_packet) {
                    socket.send_to(&protected, remote_addr).ok();
                }
            }
        });
    }
}

fn spawn_audio_decoding_thread(
    opus_payload_rx: Receiver<Vec<u8>>,
    pcm_playback_tx: Sender<Vec<f32>>,
    audio_manager: Arc<AudioManager>
) {
    thread::spawn(move || {
        while let Ok(payload) = opus_payload_rx.recv() {
            if let Ok(pcm) = audio_manager.decode_opus(&payload) {
                pcm_playback_tx.send(pcm).ok();
            }
        }
    });
}

pub fn create_bidirectional_pipeline(
    rtp_send_transport: IceTransport,
    rtp_recv_transport: IceTransport,
    rtcp_transport: IceTransport,
    local_ssrc: u32,
    remote_ssrc: u32,
    local_audio_ssrc: u32,
    remote_audio_ssrc: u32,
    dtls_keying_material: &[u8],
    i_am_client: bool,
    feed_local: Option<SyncSender<FrameRgb8>>,
    feed_remote: SyncSender<FrameRgb8>,
    stats_sender: Option<Sender<RtcpStats>>,
    shutdown_lock: Arc<RwLock<bool>>,
) -> Result<(), MediaError> {
    let mut pipeline = BidirectionalMediaPipeline::new(
        local_ssrc, 
        remote_ssrc, 
        local_audio_ssrc, 
        remote_audio_ssrc, 
        shutdown_lock, 
        stats_sender
    );
    
    pipeline.initialize_srtp(dtls_keying_material, i_am_client)?;
    pipeline.start(
        rtp_send_transport,
        rtp_recv_transport,
        rtcp_transport,
        feed_local,
        feed_remote,
    )
}
