use super::frame_encoding::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{FrameRgb8, GenerateFrameRgb8};
use super::opencvsource;
use crate::config::utils::{load_u32_or_default, load_usize_or_default};
use crate::logging::logger::Logger;
use crate::media_capture_and_processing::audio_manager::{
    AudioCapture, AudioManager, AudioPlayback,
};
use crate::media_capture_and_processing::avsync::{SharedAVSync, create_shared_avsync};
use crate::media_capture_and_processing::frame_decoding::H264Decoder;
use crate::media_capture_and_processing::mediaerror::MediaError;
use crate::media_capture_and_processing::utils::{self, BorrowedBuffer};
use crate::rtp_tools::opus_rtp_packetizer::OpusRtpPacketizer;
use crate::rtp_tools::rtcp_stats::{RtcpStats, RtcpStatsTracker};
use crate::rtp_tools::srtcp::SrtcpContext;
use crate::rtp_tools::srtp::SrtpContext;

use super::frame_decoding::DecodeFrame;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;

/// Claves SRTP: (send_key, send_salt, recv_key, recv_salt)
type SrtpKeys = ([u8; 16], [u8; 14], [u8; 16], [u8; 14]);

/// mensaje de comunicacion entre threads para rtcp
#[derive(Debug)]
pub enum RtcpMessage {
    RequestPli,
    SentRtpPacket { timestamp: u32, payload_size: usize },
}

/// configuracion de ssrcs para video y audio local y remoto
#[derive(Clone, Copy)]
pub struct SsrcConfig {
    pub local_video: u32,
    pub remote_video: u32,
    pub local_audio: u32,
    pub remote_audio: u32,
}

/// contextos srtcp para video y audio
pub struct SrtcpContexts {
    pub send_video: SrtcpContext,
    pub recv_video: SrtcpContext,
    pub send_audio: SrtcpContext,
    pub recv_audio: SrtcpContext,
}

/// trackers de estadisticas rtcp
pub struct RtcpStatsTrackers {
    pub video: Arc<Mutex<RtcpStatsTracker>>,
    pub audio: Arc<Mutex<RtcpStatsTracker>>,
}

/// canales de comunicacion rtcp
pub struct RtcpChannels {
    pub socket_tx: Sender<Vec<u8>>,
    pub socket_rx: Receiver<BorrowedBuffer>,
    pub msg_rx: Receiver<RtcpMessage>,
    pub pli_tx: Sender<()>,
}

/// parametros para crear el pipeline bidireccional
pub struct PipelineParams<'a> {
    pub ssrc_config: SsrcConfig,
    pub dtls_keying_material: &'a [u8],
    pub i_am_client: bool,
    pub feed_local: Option<SyncSender<FrameRgb8>>,
    pub feed_remote: SyncSender<FrameRgb8>,
    pub stats_sender: Option<Sender<RtcpStats>>,
    pub shutdown_lock: Arc<RwLock<bool>>,
    pub rtp_video_rx: Receiver<BorrowedBuffer>,
    pub rtp_audio_rx: Receiver<BorrowedBuffer>,
    pub rtcp_rx: Receiver<BorrowedBuffer>,
    pub rtp_send_tx: Sender<Vec<u8>>,
    pub rtcp_send_tx: Sender<Vec<u8>>,
    pub is_muted: Option<Arc<AtomicBool>>,
}

/// canales de media para envio y recepcion
pub struct MediaChannels {
    pub rtp_video_rx: Receiver<BorrowedBuffer>,
    pub rtp_audio_rx: Receiver<BorrowedBuffer>,
    pub rtcp_rx: Receiver<BorrowedBuffer>,
    pub rtp_send_tx: Sender<Vec<u8>>,
    pub rtcp_send_tx: Sender<Vec<u8>>,
}

/// feeds de frames locales y remotos
pub struct FrameFeeds {
    pub local: Option<SyncSender<FrameRgb8>>,
    pub remote: SyncSender<FrameRgb8>,
}

/// contexto para el handler de paquetes rtcp entrantes
pub struct RtcpHandlerContext<'a> {
    pub stats_tracker: &'a Arc<Mutex<RtcpStatsTracker>>,
    pub audio_stats_tracker: &'a Arc<Mutex<RtcpStatsTracker>>,
    pub avsync: &'a SharedAVSync,
    pub remote_video_ssrc: u32,
    pub remote_audio_ssrc: u32,
    pub pli_tx: &'a Sender<()>,
    pub local_ssrc: u32,
    pub shutdown_lock: &'a Arc<RwLock<bool>>,
}

/// pipeline bidireccional de media que maneja video y audio
pub struct BidirectionalMediaPipeline {
    local_ssrc: u32,
    remote_ssrc: u32,
    shutdown_lock: Arc<RwLock<bool>>,

    // Contextos Video
    srtp_send: Option<SrtpContext>,
    srtp_recv: Option<SrtpContext>,

    // Contextos Audio
    srtp_send_audio: Option<SrtpContext>,
    srtp_recv_audio: Option<SrtpContext>,

    // Contextos Control (Video)
    srtcp_send: Option<SrtcpContext>,
    srtcp_recv: Option<SrtcpContext>,

    // Contextos Control (Audio)
    srtcp_send_audio: Option<SrtcpContext>,
    srtcp_recv_audio: Option<SrtcpContext>,

    stats_sender: Option<Sender<RtcpStats>>,

    // SSRCs Audio
    local_audio_ssrc: u32,
    remote_audio_ssrc: u32,
}

// video pipeline bidireccional
impl BidirectionalMediaPipeline {
    /// crea un nuevo pipeline bidireccional con los ssrcs especificados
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
            srtp_send_audio: None,
            srtp_recv_audio: None,
            srtcp_send: None,
            srtcp_recv: None,
            srtcp_send_audio: None,
            srtcp_recv_audio: None,
            stats_sender,
        }
    }

    /// inicializa los contextos srtp/srtcp desde el material de claves dtls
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

        // Inicializar Contextos de VIDEO
        self.srtp_send = Some(SrtpContext::new(send_key, send_salt, self.local_ssrc));
        self.srtp_recv = Some(SrtpContext::new(recv_key, recv_salt, self.remote_ssrc));

        // Inicializar Contextos de AUDIO (con sus propios SSRCs)
        self.srtp_send_audio = Some(SrtpContext::new(send_key, send_salt, self.local_audio_ssrc));
        self.srtp_recv_audio = Some(SrtpContext::new(
            recv_key,
            recv_salt,
            self.remote_audio_ssrc,
        ));

        // Inicializar Contextos de CONTROL (Video)
        self.srtcp_send = Some(SrtcpContext::new(send_key, send_salt, self.local_ssrc));
        self.srtcp_recv = Some(SrtcpContext::new(recv_key, recv_salt, self.remote_ssrc));

        // Inicializar Contextos de CONTROL (Audio)
        self.srtcp_send_audio = Some(SrtcpContext::new(
            send_key,
            send_salt,
            self.local_audio_ssrc,
        ));
        self.srtcp_recv_audio = Some(SrtcpContext::new(
            recv_key,
            recv_salt,
            self.remote_audio_ssrc,
        ));

        logger.info("SRTP/SRTCP inicializado con exito (video y audio)");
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

    /// inicia el pipeline con los feeds y canales especificados
    pub fn start(
        &mut self,
        feeds: FrameFeeds,
        channels: MediaChannels,
        is_muted: Option<Arc<AtomicBool>>,
    ) -> Result<(), MediaError> {
        // Desempaquetar DTOs
        let FrameFeeds {
            local: feed_local,
            remote: feed_remote,
        } = feeds;
        let MediaChannels {
            rtp_video_rx,
            rtp_audio_rx,
            rtcp_rx,
            rtp_send_tx,
            rtcp_send_tx,
        } = channels;

        if self.srtp_send.is_none()
            || self.srtp_recv.is_none()
            || self.srtp_send_audio.is_none()
            || self.srtp_recv_audio.is_none()
            || self.srtcp_send.is_none()
            || self.srtcp_recv.is_none()
            || self.srtcp_send_audio.is_none()
            || self.srtcp_recv_audio.is_none()
        {
            return Err(MediaError::CryptoError(
                "SRTP no inicializado. Llamar a initialize_srtp() primero".to_string(),
            ));
        }

        // CONFIGURACION DE AUDIO
        let (input_device, output_device) =
            AudioManager::get_default_devices().map_err(MediaError::CaptureError)?;

        let audio_manager = Arc::new(AudioManager::new().map_err(MediaError::UnknownError)?);

        // Canales para audio
        let (audio_opus_tx, audio_opus_rx) = std::sync::mpsc::sync_channel(50);
        let (audio_net_tx, audio_net_rx) = mpsc::channel::<Vec<u8>>();

        // Iniciar Streams de Audio
        let _input_stream = audio_manager
            .start_capture(input_device, audio_opus_tx)
            .map_err(MediaError::CaptureError)?;

        let _output_stream = audio_manager
            .start_playback(output_device)
            .map_err(MediaError::CaptureError)?;

        // ------------------------------------------------------------------
        // CONFIGURACIÓN DE RED (SOCKETS VIDEO/AUDIO)
        // ------------------------------------------------------------------

        // Clonamos el socket de envío para el hilo de Audio antes de moverlo
        let rtp_send_socket_audio = rtp_send_tx.clone();

        // take contextos SRTP
        let srtp_send = self.srtp_send.take().unwrap();
        let srtp_recv = self.srtp_recv.take().unwrap();
        let srtp_send_audio = self.srtp_send_audio.take().unwrap();
        let srtp_recv_audio = self.srtp_recv_audio.take().unwrap();
        let srtcp_send = self.srtcp_send.take().unwrap();
        let srtcp_recv = self.srtcp_recv.take().unwrap();
        let srtcp_send_audio = self.srtcp_send_audio.take().unwrap();
        let srtcp_recv_audio = self.srtcp_recv_audio.take().unwrap();

        // tracker de stats compartido (Video)
        let stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            self.local_ssrc,
            self.remote_ssrc,
            self.stats_sender.clone(),
        )));

        // tracker de stats compartido (Audio)
        let audio_stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            self.local_audio_ssrc,
            self.remote_audio_ssrc,
            None, // Audio stats no se envían por el canal de stats por ahora
        )));

        // channels - SEND PATH: capture -> encode -> send
        let buffer = Arc::new(RwLock::new(None::<(FrameRgb8, u32)>));
        let (encoded_tx, encoded_rx) = mpsc::sync_channel::<(EncodedFrame, u32)>(0);
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);

        // channels - RECEIVE PATH: network -> assemble -> decode -> jitter buffer -> display
        let (assembled_tx, assembled_rx) = mpsc::sync_channel(10);
        // Channel now includes RTP timestamp for A/V sync
        let (decoded_tx, decoded_rx) = mpsc::sync_channel::<(FrameRgb8, u32)>(5);

        let (pli_tx, pli_rx) = mpsc::channel::<()>();
        let (rtcp_msg_tx, rtcp_msg_rx) = mpsc::channel::<RtcpMessage>();

        // Create A/V sync manager
        let avsync = create_shared_avsync();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        let local_ssrc = self.local_ssrc;
        let remote_ssrc = self.remote_ssrc;
        let local_audio_ssrc = self.local_audio_ssrc;

        // spawn de todas las threads

        let camera_index = load_usize_or_default("media", "camera_index", 0) as i32;
        let capture_source = opencvsource::OpencvSource::new(camera_index).map_err(|e| {
            MediaError::CaptureError(format!("no se pudo iniciar fuente de video: {:?}", e))
        })?;
        let target_fps = load_u32_or_default("media", "target_fps", 30);
        let capture_handle = Self::spawn_capture_thread(
            Arc::clone(&buffer),
            feed_local,
            Arc::clone(&shutdown_lock),
            target_fps,
            capture_source,
        )?;

        let vid_encoder = H264Encoder::new().map_err(|e| {
            MediaError::EncodingError(format!("no se pudo crear el encoder: {:?}", e))
        })?;

        let encoding_handle = Self::spawn_encoding_thread(
            Arc::clone(&buffer),
            encoded_tx,
            ready_rx,
            pli_rx,
            Arc::clone(&shutdown_lock),
            vid_encoder,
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

        // THREADS DE RECEIVING SEPARADOS
        let video_receiving_handle = Self::spawn_video_receiving_thread(
            rtp_video_rx,
            assembled_tx,
            srtp_recv,
            Arc::clone(&stats_tracker),
            Arc::clone(&shutdown_lock),
        )?;

        let audio_receiving_handle = Self::spawn_audio_receiving_thread(
            rtp_audio_rx,
            audio_net_tx,
            srtp_recv_audio,
            Arc::clone(&audio_stats_tracker),
            Arc::clone(&shutdown_lock),
        )?;

        let vid_decoder = H264Decoder::new().map_err(|e| {
            MediaError::DecodingError(format!("no se pudo crear el decoder: {:?}", e))
        })?;

        let decoding_handle = Self::spawn_decoding_thread(
            assembled_rx,
            decoded_tx,
            rtcp_msg_tx.clone(),
            Arc::clone(&shutdown_lock),
            vid_decoder,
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
            Arc::clone(&avsync),
        )?;

        let rtcp_handle = Self::spawn_rtcp_thread(
            SsrcConfig {
                local_video: local_ssrc,
                remote_video: remote_ssrc,
                local_audio: local_audio_ssrc,
                remote_audio: self.remote_audio_ssrc,
            },
            SrtcpContexts {
                send_video: srtcp_send,
                recv_video: srtcp_recv,
                send_audio: srtcp_send_audio,
                recv_audio: srtcp_recv_audio,
            },
            RtcpStatsTrackers {
                video: Arc::clone(&stats_tracker),
                audio: Arc::clone(&audio_stats_tracker),
            },
            RtcpChannels {
                socket_tx: rtcp_send_tx,
                socket_rx: rtcp_rx,
                msg_rx: rtcp_msg_rx,
                pli_tx,
            },
            avsync,
            shutdown_lock,
        )?;

        // Threads de Audio
        Self::spawn_audio_sending_thread(
            audio_opus_rx,
            rtp_send_socket_audio,
            srtp_send_audio,
            local_audio_ssrc,
            Arc::clone(&audio_stats_tracker),
            is_muted,
        );

        Self::spawn_audio_decoding_thread(audio_net_rx, audio_manager);

        capture_handle.join().ok();
        encoding_handle.join().ok();
        sending_handle.join().ok();
        video_receiving_handle.join().ok();
        audio_receiving_handle.join().ok();
        decoding_handle.join().ok();
        jitter_handle.join().ok();
        rtcp_handle.join().ok();

        Ok(())
    }

    fn spawn_capture_thread<S: GenerateFrameRgb8 + Send + 'static>(
        buffer: Arc<RwLock<Option<(FrameRgb8, u32)>>>,
        feed_local: Option<SyncSender<FrameRgb8>>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        source: S,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-capture".to_string())
            .spawn(move || {
                Self::run_with_error_logging("CAPTURE", shutdown_for_wrapper, || {
                    Self::capture_loop(buffer, feed_local, shutdown_lock, target_fps, source)
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de captura".to_string()))
    }

    fn spawn_encoding_thread<E: EncodeFrame + Send + 'static>(
        buffer: Arc<RwLock<Option<(FrameRgb8, u32)>>>,
        encoded_tx: SyncSender<(EncodedFrame, u32)>,
        ready_rx: Receiver<()>,
        pli_rx: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
        vid_encoder: E,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-encoding".to_string())
            .spawn(move || {
                Self::run_with_error_logging("ENCODING", shutdown_for_wrapper, || {
                    Self::encoding_loop(
                        buffer,
                        encoded_tx,
                        ready_rx,
                        pli_rx,
                        shutdown_lock,
                        vid_encoder,
                    )
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de encoding".to_string()))
    }

    fn spawn_sending_thread(
        encoded_rx: Receiver<(EncodedFrame, u32)>,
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

    fn spawn_video_receiving_thread(
        socket_rx: Receiver<BorrowedBuffer>,
        assembled_tx: SyncSender<(EncodedFrame, u32)>,
        srtp_recv: SrtpContext,
        stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-video-recv".to_string())
            .spawn(move || {
                Self::run_with_error_logging("VIDEO-RECV", shutdown_for_wrapper, || {
                    Self::video_receiving_loop(
                        socket_rx,
                        assembled_tx,
                        srtp_recv,
                        stats_tracker,
                        shutdown_lock,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de video receiving".to_string())
            })
    }

    fn spawn_audio_receiving_thread(
        socket_rx: Receiver<BorrowedBuffer>,
        audio_decoder_tx: Sender<Vec<u8>>,
        srtp_recv: SrtpContext,
        audio_stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-audio-recv".to_string())
            .spawn(move || {
                Self::run_with_error_logging("AUDIO-RECV", shutdown_for_wrapper, || {
                    Self::audio_receiving_loop(
                        socket_rx,
                        audio_decoder_tx,
                        srtp_recv,
                        audio_stats_tracker,
                        shutdown_lock,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de audio receiving".to_string())
            })
    }

    fn spawn_decoding_thread<D: DecodeFrame + Send + 'static>(
        assembled_rx: Receiver<(EncodedFrame, u32)>,
        decoded_tx: SyncSender<(FrameRgb8, u32)>,
        rtcp_msg_tx: Sender<RtcpMessage>,
        shutdown_lock: Arc<RwLock<bool>>,
        vid_decoder: D,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-decoding".to_string())
            .spawn(move || {
                Self::run_with_error_logging("DECODING", shutdown_for_wrapper, || {
                    Self::decoding_loop(
                        assembled_rx,
                        decoded_tx,
                        rtcp_msg_tx,
                        shutdown_lock,
                        vid_decoder,
                    )
                });
            })
            .map_err(|_| MediaError::SpawnError("fallo al spawnear thread de decoding".to_string()))
    }

    fn spawn_jitter_display_thread(
        decoded_rx: Receiver<(FrameRgb8, u32)>,
        feed_remote: SyncSender<FrameRgb8>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        initial_buffer_delay_ms: u64,
        avsync: SharedAVSync,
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
                        avsync,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de jitter/display".to_string())
            })
    }

    fn spawn_rtcp_thread(
        ssrc_config: SsrcConfig,
        srtcp_contexts: SrtcpContexts,
        stats_trackers: RtcpStatsTrackers,
        rtcp_channels: RtcpChannels,
        avsync: SharedAVSync,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-rtcp".to_string())
            .spawn(move || {
                Self::run_with_error_logging("RTCP", shutdown_for_wrapper, || {
                    Self::rtcp_handler_loop(
                        ssrc_config,
                        srtcp_contexts,
                        stats_trackers,
                        rtcp_channels,
                        avsync,
                        shutdown_lock,
                    )
                });
            })
            .map_err(|_| {
                MediaError::SpawnError("fallo al spawnear thread de RTCP handler".to_string())
            })
    }

    fn spawn_audio_sending_thread(
        opus_rx: Receiver<Vec<u8>>,
        socket: Sender<Vec<u8>>,
        mut srtp_context: SrtpContext,
        ssrc: u32,
        audio_stats_tracker: Arc<Mutex<RtcpStatsTracker>>,
        is_muted: Option<Arc<AtomicBool>>,
    ) {
        let mut packetizer = OpusRtpPacketizer::new(111, ssrc);

        thread::Builder::new()
            .name("bidir-audio-sender".to_string())
            .spawn(move || {
                let logger = Logger::new("AUDIO-SENDER", "media_call.log");
                logger.info("Hilo de envío de audio iniciado");
                let mut timestamp: u32 = 0;
                let timestamp_increment: u32 = 960; // 48kHz / 50 packets per second = 960 samples
                let silenced_frame = vec![0xF8, 0xFF, 0xFE]; // frame de silencio de Opus 

                while let Ok(opus_frame) = opus_rx.recv() {
                    let muted = is_muted
                        .as_ref()
                        .map(|m| m.load(Ordering::SeqCst))
                        .unwrap_or(false);

                    let frame_to_send = if muted { &silenced_frame } else { &opus_frame };

                    let rtp_packet = packetizer.packetize(frame_to_send);
                    let packet_size = rtp_packet.len();

                    // Encriptar
                    if let Ok(protected) = srtp_context.protect(&rtp_packet) {
                        socket.send(protected).ok();

                        // Trackear paquete enviado para RTCP SR
                        if let Ok(mut tracker) = audio_stats_tracker.lock() {
                            tracker.record_sent_packet(timestamp, packet_size);
                        }
                    }

                    timestamp = timestamp.wrapping_add(timestamp_increment);
                }
            })
            .ok();
    }

    fn spawn_audio_decoding_thread<A: AudioPlayback + 'static>(
        opus_payload_rx: Receiver<Vec<u8>>,
        audio_playback: Arc<A>,
    ) {
        thread::Builder::new()
            .name("bidir-audio-decoder".to_string())
            .spawn(move || {
                let logger = Logger::new("AUDIO-DECODER", "media_call.log");
                logger.info("Hilo de decodificación de audio iniciado");
                while let Ok(payload) = opus_payload_rx.recv() {
                    audio_playback.push_opus_packet(&payload);
                }
            })
            .ok();
    }

    pub fn get_shutdown_lock(&self) -> Arc<RwLock<bool>> {
        Arc::clone(&self.shutdown_lock)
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
        utils::trigger_shutdown(&shutdown_lock);
    }
}

pub fn create_bidirectional_pipeline(params: PipelineParams) -> Result<(), MediaError> {
    let PipelineParams {
        ssrc_config,
        dtls_keying_material,
        i_am_client,
        feed_local,
        feed_remote,
        stats_sender,
        shutdown_lock,
        rtp_video_rx,
        rtp_audio_rx,
        rtcp_rx,
        rtp_send_tx,
        rtcp_send_tx,
        is_muted,
    } = params;

    let mut pipeline = BidirectionalMediaPipeline::new(
        ssrc_config.local_video,
        ssrc_config.remote_video,
        ssrc_config.local_audio,
        ssrc_config.remote_audio,
        shutdown_lock,
        stats_sender,
    );
    pipeline.initialize_srtp(dtls_keying_material, i_am_client)?;
    pipeline.start(
        FrameFeeds {
            local: feed_local,
            remote: feed_remote,
        },
        MediaChannels {
            rtp_video_rx,
            rtp_audio_rx,
            rtcp_rx,
            rtp_send_tx,
            rtcp_send_tx,
        },
        is_muted,
    )
}
