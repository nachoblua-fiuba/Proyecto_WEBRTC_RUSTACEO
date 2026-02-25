use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{FrameRgb8, GenerateFrameRgb8};
use super::{decodedframeiterator, opencvsource};
use crate::config::utils::{load_u32_or_default, load_u8_or_default, load_usize_or_default};
use crate::ice_stun::IceTransport;
use crate::logger::logger::Logger;
use crate::media_capture_n_encoding::audio_manager::{AudioManager, AudioCapture, AudioPlayback};
use crate::media_capture_n_encoding::avsync::{create_shared_avsync, SharedAVSync};
use crate::media_capture_n_encoding::decodedframeiterator::H264Decoder;
use crate::media_capture_n_encoding::frameassembly::{FrameAssemblerConfig, RtpFrameAssembler};
use crate::media_capture_n_encoding::framejitterbuffer::FrameJitterBuffer;
use crate::media_capture_n_encoding::mediaerror::MediaError;
use crate::media_capture_n_encoding::utils::{
    demultiplexing_function, BorrowedBuffer, ConcurrentBufferPool, MessageType,
    ReaderDemultiplexerThread, UdpSocketSender,
};
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp::opus_rtp_packetizer::OpusRtpPacketizer;
use crate::rtp::rtcp::{self, Rtcp};
use crate::rtp::rtcp_stats::{RtcpStats, RtcpStatsTracker};
use crate::rtp::srtcp::SrtcpContext;
use crate::rtp::srtp::SrtpContext;

use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};
use std::sync::atomic::{AtomicBool, Ordering};
use super::decodedframeiterator::DecodeFrame;

/// Claves SRTP: (send_key, send_salt, recv_key, recv_salt)
type SrtpKeys = ([u8; 16], [u8; 14], [u8; 16], [u8; 14]);

/// comunicacion entre threads para RTCP
#[derive(Debug)]
pub enum RtcpMessage {
    RequestPli,
    SentRtpPacket { timestamp: u32, payload_size: usize },
}

/// DTO: Agrupa los SSRCs de video y audio (local y remoto)
#[derive(Clone, Copy)]
pub struct SsrcConfig {
    pub local_video: u32,
    pub remote_video: u32,
    pub local_audio: u32,
    pub remote_audio: u32,
}

/// DTO: Agrupa los contextos SRTCP para video y audio
pub struct SrtcpContexts {
    pub send_video: SrtcpContext,
    pub recv_video: SrtcpContext,
    pub send_audio: SrtcpContext,
    pub recv_audio: SrtcpContext,
}

/// DTO: Agrupa los trackers de estadisticas RTCP
pub struct RtcpStatsTrackers {
    pub video: Arc<Mutex<RtcpStatsTracker>>,
    pub audio: Arc<Mutex<RtcpStatsTracker>>,
}

/// DTO: Agrupa los canales de comunicacion RTCP
pub struct RtcpChannels {
    pub socket_tx: Sender<Vec<u8>>,
    pub socket_rx: Receiver<BorrowedBuffer>,
    pub msg_rx: Receiver<RtcpMessage>,
    pub pli_tx: Sender<()>,
}

/// DTO: Parametros para crear el pipeline bidireccional
pub struct PipelineParams<'a> {
    pub rtp_send_transport: IceTransport,
    pub rtp_recv_transport: IceTransport,
    pub rtcp_transport: IceTransport,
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

/// DTO: Agrupa los transportes ICE
pub struct IceTransports {
    pub rtp_send: IceTransport,
    pub rtp_recv: IceTransport,
    pub rtcp: IceTransport,
}

/// DTO: Agrupa los canales de media (envio y recepcion)
pub struct MediaChannels {
    pub rtp_video_rx: Receiver<BorrowedBuffer>,
    pub rtp_audio_rx: Receiver<BorrowedBuffer>,
    pub rtcp_rx: Receiver<BorrowedBuffer>,
    pub rtp_send_tx: Sender<Vec<u8>>,
    pub rtcp_send_tx: Sender<Vec<u8>>,
}

/// DTO: Agrupa los feeds de frames locales y remotos
pub struct FrameFeeds {
    pub local: Option<SyncSender<FrameRgb8>>,
    pub remote: SyncSender<FrameRgb8>,
}

/// DTO: Contexto para el handler de paquetes RTCP entrantes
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
        self.srtp_recv_audio = Some(SrtpContext::new(recv_key, recv_salt, self.remote_audio_ssrc));

        // Inicializar Contextos de CONTROL (Video)
        self.srtcp_send = Some(SrtcpContext::new(send_key, send_salt, self.local_ssrc));
        self.srtcp_recv = Some(SrtcpContext::new(recv_key, recv_salt, self.remote_ssrc));

        // Inicializar Contextos de CONTROL (Audio)
        self.srtcp_send_audio = Some(SrtcpContext::new(send_key, send_salt, self.local_audio_ssrc));
        self.srtcp_recv_audio = Some(SrtcpContext::new(recv_key, recv_salt, self.remote_audio_ssrc));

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

    pub fn start(
        &mut self,
        transports: IceTransports,
        feeds: FrameFeeds,
        channels: MediaChannels,
        is_muted: Option<Arc<AtomicBool>>
    ) -> Result<(), MediaError> {
        // Desempaquetar DTOs
        let IceTransports { rtp_send: rtp_send_transport, rtp_recv: _rtp_recv_transport, rtcp: rtcp_transport } = transports;
        let FrameFeeds { local: feed_local, remote: feed_remote } = feeds;
        let MediaChannels { rtp_video_rx, rtp_audio_rx, rtcp_rx, rtp_send_tx, rtcp_send_tx } = channels;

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

        let remote_rtp_addr = *rtp_send_transport.remote_addr();
        let remote_rtcp_addr = *rtcp_transport.remote_addr();

        // CONFIGURACION DE AUDIO
        let (input_device, output_device) = AudioManager::get_default_devices()
            .map_err(|e| {
                eprintln!("Error obteniendo dispositivos de audio: {}. Continuando sin audio.", e);
                MediaError::CaptureError(e)
            })?;
        
        let audio_manager = Arc::new(AudioManager::new().map_err(|e| MediaError::UnknownError(e))?);

        // Canales para audio
        let (audio_opus_tx, audio_opus_rx) = std::sync::mpsc::sync_channel(50);
        let (audio_net_tx, audio_net_rx) = mpsc::channel::<Vec<u8>>();

        // Iniciar Streams de Audio
        let _input_stream = audio_manager
            .start_capture(input_device, audio_opus_tx)
            .map_err(|e| MediaError::CaptureError(e))?;
            
        let _output_stream = audio_manager
            .start_playback(output_device)
            .map_err(|e| MediaError::CaptureError(e))?;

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
        let capture_source = opencvsource::OpencvSource::new(camera_index).map_err(|e| MediaError::CaptureError(format!("no se pudo iniciar fuente de video: {:?}", e)))?;
        let target_fps = load_u32_or_default("media", "target_fps", 30);
        let capture_handle = Self::spawn_capture_thread(
            Arc::clone(&buffer),
            feed_local,
            Arc::clone(&shutdown_lock),
            target_fps,
            capture_source,
        )?;

        let vid_encoder = H264Encoder::new().map_err(|e| MediaError::EncodingError(format!("no se pudo crear el encoder: {:?}", e)))?;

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

        let vid_decoder = H264Decoder::new().map_err(|e| MediaError::DecodingError(format!("no se pudo crear el decoder: {:?}", e)))?;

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
            remote_rtcp_addr,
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
            remote_rtp_addr,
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
        mut vid_encoder: E,
    ) -> Result<thread::JoinHandle<()>, MediaError> {
        let shutdown_for_wrapper = Arc::clone(&shutdown_lock);
        thread::Builder::new()
            .name("bidir-encoding".to_string())
            .spawn(move || {
                Self::run_with_error_logging("ENCODING", shutdown_for_wrapper, || {
                    Self::encoding_loop(buffer, encoded_tx, ready_rx, pli_rx, shutdown_lock, vid_encoder)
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
                    Self::decoding_loop(assembled_rx, decoded_tx, rtcp_msg_tx, shutdown_lock, vid_decoder)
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
        remote_addr: SocketAddr,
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
                        remote_addr,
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
        remote_addr: SocketAddr,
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

                    let muted = is_muted.as_ref()
                        .map(|m| m.load(Ordering::SeqCst))
                        .unwrap_or(false);

                    let frame_to_send = if muted {
                        &silenced_frame
                    } else {
                        &opus_frame
                    };
                    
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

    fn capture_loop<S: GenerateFrameRgb8>(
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
        logger.info("Usando timestamps RTP basados en reloj 90kHz");

        loop {
            if Self::check_shutdown(&shutdown_lock) {
                logger.info("Shutdown");
                break Ok(());
            }

            let frame =match source.next_frame() {
                Ok(f) => f,
                Err(_) => {
                    logger.error("Error capturando frame, intentando de nuevo...");
                    continue;
                },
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
                // Catch-up si nos atrasamos
                next_frame_time = now;
            }
        }
    }
}

    fn encoding_loop<E: EncodeFrame>(
        buffer: Arc<RwLock<Option<(FrameRgb8, u32)>>>,
        sender: SyncSender<(EncodedFrame, u32)>,
        receiver: Receiver<()>,
        pli_receiver: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
        mut vid_encoder: E,
    ) -> Result<(), MediaError> {

        let logger = Logger::new("BIDIR-ENCODING", "media_call.log");
        loop {
            if Self::check_shutdown(&shutdown_lock) {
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
                        let encoded = vid_encoder
                            .encode(frame)
                            .map_err(|_| MediaError::EncodingError("fallo al encodear".to_string()))?;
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

    fn srtp_sending_loop(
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
            if Self::check_shutdown(&shutdown_lock) {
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

    fn video_receiving_loop(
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
        let mut last_log = Instant::now();

        loop {
            if Self::check_shutdown(&shutdown_lock) {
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
                            if srtp_failures % 100 == 0 {
                                logger.error(&format!(
                                    "SRTP unprotect failed {} times! Last error: {:?}",
                                    srtp_failures, e
                                ));
                            }
                            continue;
                        }
                    };

                    Self::track_received_packet(&rtp_packet, &stats_tracker);

                    if let Some((frame, ts)) = assembler.add_packet(&rtp_packet) {
                        // try_send en vez de send para no bloquear
                        if assembled_tx.try_send((frame, ts)).is_err() {
                            decoder_send_failures += 1;
                            if decoder_send_failures % 10 == 0 {
                                logger.warn(&format!(
                                    "Decoder channel full {} times, dropping frame",
                                    decoder_send_failures
                                ));
                            }
                        }
                    }

                    // Log stats cada 5 segundos
                    if last_log.elapsed().as_secs() >= 5 {
                        logger.info(&format!(
                            "VIDEO RECV: processed={} srtp_fails={} decoder_send_fails={}",
                            packets_processed, srtp_failures, decoder_send_failures
                        ));
                        last_log = Instant::now();
                    }
                }
                Err(e) => {
                    logger.error(&format!("Channel recv error: {:?}", e));
                    break Ok(());
                }
            }
        }
    }

    fn audio_receiving_loop(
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
            if Self::check_shutdown(&shutdown_lock) {
                logger.info(&format!("shutdown - processed={} packets", packets_processed));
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
                        logger.info(&format!("AUDIO RECV: processed={} packets", packets_processed));
                        last_log = Instant::now();
                    }
                }
                Err(_) => {
                    break Ok(());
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
    fn decoding_loop<D: DecodeFrame>(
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
            if Self::check_shutdown(&shutdown_lock) {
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

    fn jitter_display_loop(
        decoded_rx: Receiver<(FrameRgb8, u32)>,
        display_tx: SyncSender<FrameRgb8>,
        shutdown_lock: Arc<RwLock<bool>>,
        target_fps: u32,
        initial_buffer_delay_ms: u64,
        avsync: SharedAVSync,
    ) -> Result<(), MediaError> {
        let frame_interval = Duration::from_secs_f64(1.0 / target_fps as f64);
        let mut buffer = FrameJitterBuffer::with_avsync(
            Duration::from_millis(initial_buffer_delay_ms),
            avsync,
        );

        let logger = Logger::new("BIDIR-JITTER-DISPLAY", "media_call.log");
        let mut next_display_time = Instant::now();

        loop {
            if Self::check_shutdown(&shutdown_lock) {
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
                sleep(Duration::from_millis(ms.min(frame_interval.as_millis() as u64)));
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
                sleep(Duration::from_millis(5));
            }
        }
    }

    /// handler RTCP unificado
    fn rtcp_handler_loop(
        remote_rtcp_addr: SocketAddr,
        ssrc_config: SsrcConfig,
        srtcp_contexts: SrtcpContexts,
        stats_trackers: RtcpStatsTrackers,
        rtcp_channels: RtcpChannels,
        avsync: SharedAVSync,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        // Desempaquetar DTOs acceso mas facil
        let SsrcConfig { local_video: local_ssrc, remote_video: remote_ssrc, local_audio: local_audio_ssrc, remote_audio: remote_audio_ssrc } = ssrc_config;
        let RtcpChannels { socket_tx, socket_rx, msg_rx: rtcp_msg_rx, pli_tx } = rtcp_channels;
        let RtcpStatsTrackers { video: stats_tracker, audio: audio_stats_tracker } = stats_trackers;
        let SrtcpContexts { send_video: mut srtcp_send, recv_video: mut srtcp_recv, send_audio: mut srtcp_send_audio, recv_audio: mut srtcp_recv_audio } = srtcp_contexts;

        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        logger.info(&format!(
            "handler RTCP iniciado - local_video={:08X}, remote_video={:08X}, local_audio={:08X}, remote_audio={:08X}",
            local_ssrc, remote_ssrc, local_audio_ssrc, remote_audio_ssrc
        ));

        let sr_interval_secs = load_usize_or_default("rtcp", "sr_interval_secs", 5) as u64;
        let stats_report_interval_secs =
            load_usize_or_default("rtcp", "stats_report_interval_secs", 10) as u64;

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
                logger.info("shutdown, enviando BYE (video y audio)");
                Self::send_bye(&socket_tx, remote_rtcp_addr, local_ssrc, &mut srtcp_send);
                Self::send_bye(&socket_tx, remote_rtcp_addr, local_audio_ssrc, &mut srtcp_send_audio);
                break Ok(());
            }

            // procesar mensajes internos
            Self::process_rtcp_messages(&rtcp_msg_rx, &mut pending_pli, &mut current_timestamp);

            // enviar PLI si fue solicitado (solo video)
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

            // enviar SR periodico con bloque RR (Video)
            if last_sr_time.elapsed() >= sr_interval {
                // Video SR
                Self::send_sr(
                    &socket_tx,
                    remote_rtcp_addr,
                    current_timestamp,
                    &stats_tracker,
                    &mut srtcp_send,
                );
                
                // Audio SR (inmediatamente después del video SR)
                Self::send_audio_sr(
                    &socket_tx,
                    remote_rtcp_addr,
                    &audio_stats_tracker,
                    &mut srtcp_send_audio,
                );
                
                last_sr_time = Instant::now();
            }

            // snapshot de estadisticas periodico para monitoreo
            if last_stats_report.elapsed() >= stats_report_interval {
                Self::log_stats_report(&stats_tracker);
                Self::log_audio_stats_report(&audio_stats_tracker);
                last_stats_report = Instant::now();
            }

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
                &mut rtcp_buffer,
            ) {
                break Ok(());
            }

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
        if let Ok(srtcp_bytes) = srtcp_send.protect(&pli.a_bytes()) {
            let _ = socket_tx.send(srtcp_bytes);
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("PLI enviado a {:08X}", remote_ssrc));
        }
    }

    /// enviar SR (Sender Report) con bloque RR
    fn send_sr(
        socket_tx: &Sender<Vec<u8>>,
        _remote_addr: SocketAddr,
        _current_timestamp: u32,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        srtcp_send: &mut SrtcpContext,
    ) {
        if let Ok(mut tracker) = stats_tracker.lock() {
            let sr = tracker.generate_sr_auto();

            if let Ok(srtcp_bytes) = srtcp_send.protect(&sr.a_bytes()) {
                let _ = socket_tx.send(srtcp_bytes);
                if let Some(ref si) = sr.sender_info {
                    let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                    logger.info(&format!(
                        "SR enviado: rtp_ts={}, {} paquetes enviados, {} octetos | RR: recibidos={}, perdidos={}, jitter={}",
                        si.rtp_timestamp,
                        si.packet_count,
                        si.octet_count,
                        tracker.receiver_stats.packets_received,
                        tracker.receiver_stats.cumulative_lost(),
                        tracker.receiver_stats.jitter as u32
                    ));
                }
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
            logger.info(&format!("reporte de estadisticas VIDEO:\n{}", stats));
        }
    }

    /// loguear reporte de estadisticas de audio
    fn log_audio_stats_report(audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
        if let Ok(tracker) = audio_stats_tracker.lock() {
            let stats = tracker.snapshot_and_report();
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("reporte de estadisticas AUDIO:\n{}", stats));
        }
    }

    /// enviar SR (Sender Report) de audio
    fn send_audio_sr(
        socket_tx: &Sender<Vec<u8>>,
        _remote_addr: SocketAddr,
        audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        srtcp_send_audio: &mut SrtcpContext,
    ) {
        if let Ok(mut tracker) = audio_stats_tracker.lock() {
            let sr = tracker.generate_sr_auto();

            if let Ok(srtcp_bytes) = srtcp_send_audio.protect(&sr.a_bytes()) {
                let _ = socket_tx.send(srtcp_bytes);
                if let Some(ref si) = sr.sender_info {
                    let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                    logger.info(&format!(
                        "AUDIO SR enviado: rtp_ts={}, {} paquetes enviados, {} octetos | RR: recibidos={}, perdidos={}, jitter={}",
                        si.rtp_timestamp,
                        si.packet_count,
                        si.octet_count,
                        tracker.receiver_stats.packets_received,
                        tracker.receiver_stats.cumulative_lost(),
                        tracker.receiver_stats.jitter as u32
                    ));
                }
            }
        }
    }

    /// recibir y manejar paquetes RTCP entrantes
    fn receive_and_handle_rtcp(
        socket_rx: &Receiver<BorrowedBuffer>,
        srtcp_recv: &mut SrtcpContext,
        srtcp_recv_audio: &mut SrtcpContext,
        ctx: &RtcpHandlerContext,
        _buf: &mut [u8],
    ) -> bool {
        match socket_rx.try_recv() {
            Ok(buf) => {
                // Try to decrypt with video context first, then audio context
                let rtcp_bytes = match srtcp_recv.unprotect(buf.get_data()) {
                    Ok(b) => b,
                    Err(_) => {
                        // Video decrypt failed, try audio context
                        match srtcp_recv_audio.unprotect(buf.get_data()) {
                            Ok(b) => b,
                            Err(_) => return false, // Both failed
                        }
                    }
                };

                match Rtcp::desde_bytes(&rtcp_bytes) {
                    Ok(rtcp) => Self::handle_rtcp_packet(&rtcp, ctx),
                    Err(e) => {
                        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                        logger.error(&format!("fallo al parsear RTCP: {}", e));
                        false
                    }
                }
            }
            Err(TryRecvError::Empty) => false,
            Err(TryRecvError::Disconnected) => true,
        }
    }

    /// manejar un paquete RTCP individual
    fn handle_rtcp_packet(
        rtcp: &Rtcp,
        ctx: &RtcpHandlerContext,
    ) -> bool {
        let RtcpHandlerContext {
            stats_tracker, audio_stats_tracker, avsync,
            remote_video_ssrc, remote_audio_ssrc, pli_tx,
            local_ssrc, shutdown_lock
        } = ctx;

        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        if rtcp.es_sr() {
            // Extract sender info for A/V sync
            if let Some(ref sender_info) = rtcp.sender_info {
                let ssrc = rtcp.ssrc_emisor;
                
                // Update A/V sync mapping based on which stream sent this SR
                if ssrc == *remote_video_ssrc {
                    logger.info(&format!(
                        "Video SR recibido: NTP={}, RTP={}",
                        sender_info.ntp_timestamp, sender_info.rtp_timestamp
                    ));
                    if let Ok(mut tracker) = stats_tracker.lock() {
                        tracker.process_incoming_sr(rtcp);
                    }
                    // Update video sync mapping
                    if let Ok(mut sync) = avsync.write() {
                        sync.update_video_mapping(
                            sender_info.ntp_timestamp,
                            sender_info.rtp_timestamp,
                        );
                    }
                } else if ssrc == *remote_audio_ssrc {
                    logger.info(&format!(
                        "Audio SR recibido: NTP={}, RTP={}",
                        sender_info.ntp_timestamp, sender_info.rtp_timestamp
                    ));
                    if let Ok(mut tracker) = audio_stats_tracker.lock() {
                        tracker.process_incoming_sr(rtcp);
                    }
                    // Update audio sync mapping
                    if let Ok(mut sync) = avsync.write() {
                        sync.update_audio_mapping(
                            sender_info.ntp_timestamp,
                            sender_info.rtp_timestamp,
                        );
                    }
                } else {
                    logger.info(&format!(
                        "SR recibido de SSRC desconocido: {:08X} (expected video={:08X} or audio={:08X})",
                        ssrc, *remote_video_ssrc, *remote_audio_ssrc
                    ));
                }
            }
        } else if rtcp.es_rr() {
            logger.info("RR recibido");
            if let Ok(mut tracker) = stats_tracker.lock() {
                tracker.process_incoming_rr(rtcp);
            }
        } else if rtcp.es_pli() {
            if let Some(ssrc_media) = rtcp.ssrc_media {
                if ssrc_media == *local_ssrc {
                    logger.info("PLI recibido para nuestro stream");
                    let _ = pli_tx.send(());
                }
            }
        } else if rtcp.es_bye() {
            logger.info("BYE recibido");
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
}

pub fn create_bidirectional_pipeline(params: PipelineParams) -> Result<(), MediaError> {
    let PipelineParams {
        rtp_send_transport,
        rtp_recv_transport,
        rtcp_transport,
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
        IceTransports {
            rtp_send: rtp_send_transport,
            rtp_recv: rtp_recv_transport,
            rtcp: rtcp_transport,
        },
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
        is_muted
    )
}