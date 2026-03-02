use crate::config::utils::{load_int, load_int_or_default};
use crate::ice_stun::{Component, IceTransport};
use crate::logging::logger::SimpleLogger;
use crate::media_capture_and_processing::framergb8::FrameRgb8;
use crate::media_capture_and_processing::media_pipeline::{
    BidirectionalMediaPipeline, FrameFeeds, MediaChannels,
};
use crate::media_capture_and_processing::multiplexing_n_demultiplexing::{
    MessageType, UdpSocketDemultiplexerThread, UdpSocketMultiplexerThread, demultiplexing_function,
};
use crate::media_capture_and_processing::utils::{BorrowedBuffer, ConcurrentBufferPool};
use crate::peer::errors::PeerError;
use crate::peer::peer_logic::Peer;
use crate::rtp_tools::rtcp_stats::RtcpStats;
use crate::sctp::file_transfer_message::UiEvent;
use crate::ui::file_transfer_logic::SctpManager;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct UserInfo {
    pub id: u64,
    pub name: String,
    pub status: String,
}

/// Resultado del setup de una llamada
pub struct CallSetup {
    pub remote_frame_rx: Receiver<FrameRgb8>,
    pub local_frame_rx: Receiver<FrameRgb8>,
    pub shutdown: Arc<RwLock<bool>>,
    pub stat_rx: Option<Receiver<RtcpStats>>,
    pub sctp_manager: Option<SctpManager>,
    pub sctp_rx: Option<Receiver<UiEvent>>,
    pub demux_thread: UdpSocketDemultiplexerThread,
    pub mux_thread: UdpSocketMultiplexerThread,
    pub is_muted: Arc<AtomicBool>,
}

struct MediaRxChannels {
    rtp_video_rx: Receiver<BorrowedBuffer>,
    rtp_audio_rx: Receiver<BorrowedBuffer>,
    rtcp_rx: Receiver<BorrowedBuffer>,
    sctp_rx: Receiver<BorrowedBuffer>,
}

struct MediaTxChannels {
    rtp_video_tx: Sender<BorrowedBuffer>,
    rtp_audio_tx: Sender<BorrowedBuffer>,
    rtcp_tx: Sender<BorrowedBuffer>,
    sctp_rx_tx: Sender<BorrowedBuffer>,
    stat_tx: Sender<RtcpStats>,
    local_frame_tx: mpsc::SyncSender<FrameRgb8>,
    remote_frame_tx: mpsc::SyncSender<FrameRgb8>,
}

struct FrameRxChannels {
    local_frame_rx: Receiver<FrameRgb8>,
    remote_frame_rx: Receiver<FrameRgb8>,
    stat_rx: Receiver<RtcpStats>,
}

type DemuxMuxType = (
    UdpSocketDemultiplexerThread,
    UdpSocketMultiplexerThread,
    Sender<Vec<u8>>,
    Sender<Vec<u8>>,
    Sender<Vec<u8>>,
);

/// Conectar y hacer login
pub fn login(
    server_ip: &str,
    server_port: u16,
    username: &str,
    password: &str,
) -> Result<(Peer, u64), PeerError> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    logger.info(&format!(
        "[Logic] Conectando a {}:{} como '{}'",
        server_ip, server_port, username
    ));
    // Conectar
    let mut peer = Peer::connect(server_ip, server_port, username)?;
    // Login
    let user_id = peer.login(username, password)?;
    logger.info(&format!("[Logic] Login exitoso, user_id={}", user_id));

    Ok((peer, user_id))
}

/// Conectar y registrar nuevo usuario
pub fn register(
    server_ip: &str,
    server_port: u16,
    username: &str,
    password: &str,
) -> Result<(), PeerError> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    logger.info(&format!(
        "[Logic] Conectando a {}:{} para registrar '{}'",
        server_ip, server_port, username
    ));
    // Conectar
    let mut peer = Peer::connect(server_ip, server_port, username)?;

    // Registrar
    peer.register(username, password)?;
    logger.info(&format!("[Logic] Registro exitoso para '{}'", username));

    Ok(())
}

/// Obtener lista de usuarios
pub fn get_users(peer: &mut Peer) -> Result<(), PeerError> {
    peer.get_users()?;
    Ok(())
}

/// Iniciar llamada (caller)
pub fn initiate_call(peer: &mut Peer, callee_id: u64) -> Result<Option<CallSetup>, String> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    logger.info(&format!(
        "[Logic] Iniciando llamada al usuario ID={}",
        callee_id
    ));
    let mut agent = peer.start_videocall(callee_id).map_err(|e| {
        logger.error(&format!("Error iniciando llamada: {:?}", e));
        format!("Error starting call: {:?}", e)
    })?;

    let transports = peer.receive_answer_and_connect(&mut agent).map_err(|e| {
        logger.error(&format!("Error en conexión ICE: {:?}", e));
        format!("Error connecting ICE: {:?}", e)
    })?;

    match transports {
        Some(transports) => {
            let (rtp_transport, _rtcp_transport) =
                setup_secure_transports(transports, true, &logger)?;

            // Desempaquetar 4 valores
            let (v_send, v_recv, a_send, a_recv) = get_ssrcs(peer)?;

            // Pasar los 4 valores
            let setup = setup_pipelines(rtp_transport, v_send, v_recv, a_send, a_recv, true)?;
            logger.info("[Logic] Llamada iniciada exitosamente");
            Ok(Some(setup))
        }
        None => {
            logger.warn("La llamada fue rechazada o no se pudo establecer");
            Ok(None)
        }
    }
}

/// Aceptar llamada
pub fn accept_call(
    peer: &mut Peer,
    caller_id: u64,
    users: Vec<UserInfo>,
) -> Result<Option<CallSetup>, String> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    let caller = users.iter().find(|u| u.id == caller_id);
    match caller {
        Some(caller) if (caller.status == "connected" || caller.status == "busy") => {
            let transports = peer.join_videocall(caller_id).map_err(|e| {
                logger.error(&format!("Error uniéndose a llamada: {:?}", e));
                format!("Error joining call: {:?}", e)
            })?;

            let (rtp_transport, _rtcp_transport) =
                setup_secure_transports(transports, false, &logger)?;

            // Desempaquetar 4 valores
            let (v_send, v_recv, a_send, a_recv) = get_ssrcs(peer)?;

            // Pasar los 4 valores
            let setup = setup_pipelines(rtp_transport, v_send, v_recv, a_send, a_recv, false)?;
            logger.info("[Logic] Llamada aceptada exitosamente");
            Ok(Some(setup))
        }
        Some(_caller) => {
            logger.info(&format!(
                "[Logic] Usuario de ID={} no esta conectado",
                caller_id
            ));
            Ok(None)
        }
        None => Ok(None),
    }
}

/// Rechazar llamada
pub fn reject_call(peer: &mut Peer, caller_id: u64, users: Vec<UserInfo>) -> Result<(), String> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    let caller = users.iter().find(|u| u.id == caller_id);
    match caller {
        Some(caller) if (caller.status == "connected" || caller.status == "busy") => {
            let _ = peer.reject_call(caller_id);
            logger.info(&format!("[Logic] Llamada de ID={} rechazada", caller_id));
        }
        Some(_caller) => {
            logger.info(&format!(
                "[Logic] Usuario de ID={} no esta conectado",
                caller_id
            ));
        }
        None => {}
    }

    Ok(())
}

/// envia timeout para llamada
pub fn send_timeout(peer: &mut Peer, caller_id: u64) -> Result<(), String> {
    let logger = SimpleLogger::new("TIMEOUT LOGIC", "videocall.log");
    let _ = peer.send_timeout(caller_id);
    logger.info("[Logic] Tiempo de espera finalizado");

    Ok(())
}

/// Espera llamada entrante
pub fn wait_for_incoming_call(peer: &mut Peer) -> Result<(u64, String), PeerError> {
    let (caller_id, caller_name) = peer.wait_for_incoming_call()?;

    Ok((caller_id, caller_name))
}

/// Colgar llamada
pub fn hangup(peer: &mut Peer) -> Result<(), PeerError> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    logger.info("[Logic] colgando");

    peer.hangup()?;
    logger.info("[Logic] Llamada terminada");
    Ok(())
}

/// Separar transports en RTP y RTCP
fn split_rtp_rtcp(transports: Vec<IceTransport>) -> Result<(IceTransport, IceTransport), String> {
    let mut rtp_transport = None;
    let mut rtcp_transport = None;

    for t in transports {
        match t.component() {
            Component::RTP => rtp_transport = Some(t),
            Component::RTCP => rtcp_transport = Some(t),
        }
    }

    let rtp =
        rtp_transport.ok_or_else(|| "No vino transport RTP desde el otro peer".to_string())?;

    let rtcp =
        rtcp_transport.ok_or_else(|| "No vino transport RTCP desde el otro peer".to_string())?;

    Ok((rtp, rtcp))
}

/// Setup de conexión segura (DTLS) para los transports de RTP y RTCP
fn setup_secure_transports(
    transports: Vec<IceTransport>,
    is_caller: bool,
    logger: &SimpleLogger,
) -> Result<(IceTransport, IceTransport), String> {
    let (mut rtp_transport, mut rtcp_transport) = split_rtp_rtcp(transports)?;
    logger.debug("Inicializando DTLS para RTP...");
    rtp_transport.init_dtls_with_role(is_caller).map_err(|e| {
        logger.error(&format!("Error inicializando DTLS RTP: {}", e));
        format!("DTLS RTP init failed: {}", e)
    })?;
    rtcp_transport.init_dtls_with_role(is_caller).map_err(|e| {
        logger.error(&format!("Error inicializando DTLS RTP: {}", e));
        format!("DTLS RTP init failed: {}", e)
    })?;

    rtp_transport.connect_dtls().map_err(|e| {
        logger.error(&format!("Error en handshake DTLS RTP: {}", e));
        format!("DTLS RTP handshake failed: {}", e)
    })?;
    rtcp_transport.connect_dtls().map_err(|e| {
        logger.error(&format!("Error en handshake DTLS RTP: {}", e));
        format!("DTLS RTP handshake failed: {}", e)
    })?;

    Ok((rtp_transport, rtcp_transport))
}

/// Obtiene los SSRCs de sender y receiver para video y audio desde el peer, asumiendo un orden específico. Si no hay audio, se asigna 0 al SSRC de audio.
fn get_ssrcs(peer: &Peer) -> Result<(u32, u32, u32, u32), String> {
    let ssrcs_sender = peer.get_ssrc_sender();
    let ssrcs_receiver = peer.get_ssrc_receiver();
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        logger.error("No hay SSRCs disponibles");
        return Err("No SSRCs available".into());
    }
    // Asumimos orden: [0] es Video, [1] es Audio (según como los insertamos en create_media)
    let video_ssrc_sender = ssrcs_sender[0].id();
    let audio_ssrc_sender = if ssrcs_sender.len() > 1 {
        ssrcs_sender[1].id()
    } else {
        0
    };
    let video_ssrc_receiver = ssrcs_receiver[0].id();
    let audio_ssrc_receiver = if ssrcs_receiver.len() > 1 {
        ssrcs_receiver[1].id()
    } else {
        0
    };
    logger.info(&format!(
        "SSRCs: VidSend={} VidRecv={} AudSend={} AudRecv={}",
        video_ssrc_sender, video_ssrc_receiver, audio_ssrc_sender, audio_ssrc_receiver
    ));
    Ok((
        video_ssrc_sender,
        video_ssrc_receiver,
        audio_ssrc_sender,
        audio_ssrc_receiver,
    ))
}

/// Setup de pipelines de video (sender y receiver)
fn create_media_channels() -> (MediaTxChannels, MediaRxChannels, FrameRxChannels) {
    let (local_frame_tx, local_frame_rx) = mpsc::sync_channel(30);
    let (remote_frame_tx, remote_frame_rx) = mpsc::sync_channel(30);
    let (stat_tx, stat_rx) = mpsc::channel::<RtcpStats>();
    let (rtp_video_tx, rtp_video_rx) = mpsc::channel::<BorrowedBuffer>();
    let (rtp_audio_tx, rtp_audio_rx) = mpsc::channel::<BorrowedBuffer>();
    let (rtcp_tx, rtcp_rx) = mpsc::channel::<BorrowedBuffer>();
    let (sctp_rx_tx, sctp_rx) = mpsc::channel::<BorrowedBuffer>();
    (
        MediaTxChannels {
            rtp_video_tx,
            rtp_audio_tx,
            rtcp_tx,
            sctp_rx_tx,
            stat_tx,
            local_frame_tx,
            remote_frame_tx,
        },
        MediaRxChannels {
            rtp_video_rx,
            rtp_audio_rx,
            rtcp_rx,
            sctp_rx,
        },
        FrameRxChannels {
            local_frame_rx,
            remote_frame_rx,
            stat_rx,
        },
    )
}

fn build_demux_map(
    tx: &MediaTxChannels,
    ssrc_receiver: u32,
    audio_ssrc_receiver: u32,
) -> std::collections::HashMap<MessageType, Sender<BorrowedBuffer>> {
    std::collections::HashMap::from([
        (MessageType::SRTP(ssrc_receiver), tx.rtp_video_tx.clone()),
        (
            MessageType::SRTP(audio_ssrc_receiver),
            tx.rtp_audio_tx.clone(),
        ),
        (MessageType::SRTCP, tx.rtcp_tx.clone()),
        (MessageType::SCTP, tx.sctp_rx_tx.clone()),
    ])
}

fn create_demux_mux(
    rtp_transport: &IceTransport,
    tx: &MediaTxChannels,
    ssrc_receiver: u32,
    audio_ssrc_receiver: u32,
    shutdown: Arc<RwLock<bool>>,
) -> Result<DemuxMuxType, String> {
    let map = build_demux_map(tx, ssrc_receiver, audio_ssrc_receiver);
    let rtp_send_socket = rtp_transport
        .socket()
        .try_clone()
        .map_err(|_| "fallo al clonar socket RTP send".to_string())?;
    let rtp_recv_socket = rtp_transport
        .socket()
        .try_clone()
        .map_err(|_| "fallo al clonar socket RTP recv".to_string())?;
    let buffer_pool = ConcurrentBufferPool::new(2048, 1000);
    let inactivity_timeout_ms = load_int_or_default("media", "socket_read_timeout_ms", 5000);
    let inactivity_timeout = if inactivity_timeout_ms > 0 {
        Some(Duration::from_millis(inactivity_timeout_ms))
    } else {
        None
    };
    let demux_thread = UdpSocketDemultiplexerThread::new(
        buffer_pool,
        map,
        demultiplexing_function,
        rtp_recv_socket,
        inactivity_timeout,
    );
    let remote_rtp_addr = *rtp_transport.remote_addr();
    let mux_thread =
        UdpSocketMultiplexerThread::new(rtp_send_socket, remote_rtp_addr, Some(shutdown));
    let rtp_send_tx = mux_thread.request_sender();
    let rtcp_send_tx = mux_thread.request_sender();
    let sctp_send_tx = mux_thread.request_sender();
    Ok((
        demux_thread,
        mux_thread,
        rtp_send_tx,
        rtcp_send_tx,
        sctp_send_tx,
    ))
}

fn resolve_sctp_addrs(
    rtp_transport: &IceTransport,
    is_caller: bool,
    logger: &SimpleLogger,
) -> (SocketAddr, SocketAddr) {
    let remote_ip = rtp_transport.remote_addr().ip();
    let local_ip = match rtp_transport.socket().local_addr() {
        Ok(addr) => addr.ip(),
        Err(e) => {
            logger.error(&format!("[SCTP] Error obteniendo dirección local: {}", e));
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(0, 0, 0, 0))
        }
    };
    let local_port = load_int("ui", "local_port").unwrap_or(9001);
    let remote_port = load_int("ui", "remote_port").unwrap_or(9002);
    let local_sctp_port = if is_caller {
        local_port as u16
    } else {
        remote_port as u16
    };
    let remote_sctp_port = if is_caller {
        remote_port as u16
    } else {
        local_port as u16
    };
    (
        SocketAddr::new(local_ip, local_sctp_port),
        SocketAddr::new(remote_ip, remote_sctp_port),
    )
}

fn init_sctp_block(
    rtp_transport: &IceTransport,
    sctp_rx: Receiver<BorrowedBuffer>,
    sctp_send_tx: Sender<Vec<u8>>,
    is_caller: bool,
    logger: &SimpleLogger,
) -> (Option<SctpManager>, Option<Receiver<UiEvent>>) {
    let (local_addr, remote_addr) = resolve_sctp_addrs(rtp_transport, is_caller, logger);
    logger.info(&format!(
        "[SCTP] Inicializando SCTP: local={}, remote={}",
        local_addr, remote_addr
    ));
    let (sctp_to_network_tx, sctp_to_network_rx) = mpsc::channel::<Vec<u8>>();
    let logger_tx = logger.clone();
    thread::spawn(move || {
        logger_tx.info("[SCTP-ADAPTER-TX] Thread iniciado");
        while let Ok(vec) = sctp_to_network_rx.recv() {
            if sctp_send_tx.send(vec).is_err() {
                break;
            }
        }
    });
    match init_sctp_shared_socket(local_addr, remote_addr, sctp_rx, sctp_to_network_tx) {
        Ok((manager, rx)) => {
            logger.info("[SCTP] SCTP inicializado exitosamente");
            (Some(manager), Some(rx))
        }
        Err(e) => {
            logger.error(&format!("[SCTP] Error: {}", e));
            (None, None)
        }
    }
}

fn start_pipeline_thread(
    mut pipeline: BidirectionalMediaPipeline,
    frames: FrameFeeds,
    rx: MediaRxChannels,
    rtp_send_tx: Sender<Vec<u8>>,
    rtcp_send_tx: Sender<Vec<u8>>,
    is_muted: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        if let Err(e) = pipeline.start(
            frames,
            MediaChannels {
                rtp_video_rx: rx.rtp_video_rx,
                rtp_audio_rx: rx.rtp_audio_rx,
                rtcp_rx: rx.rtcp_rx,
                rtp_send_tx,
                rtcp_send_tx,
            },
            Some(is_muted),
        ) {
            SimpleLogger::new("PIPELINE-THREAD", "videocall.log")
                .error(&format!("[PIPELINE-THREAD] Error: {:?}", e));
        }
    });
}

fn init_pipeline(
    pipeline: &mut BidirectionalMediaPipeline,
    rtp_transport: &IceTransport,
    is_caller: bool,
) -> Result<(), String> {
    let keying_material = rtp_transport
        .get_srtp_keying_material()
        .map_err(|e| format!("Error exportando claves SRTP: {}", e))?;
    pipeline
        .initialize_srtp(&keying_material, is_caller)
        .map_err(|e| format!("Error initializing SRTP: {:?}", e))?;
    Ok(())
}

/// Hace el seteo de todos los pipelines y sockets multimedia
fn setup_pipelines(
    rtp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    audio_ssrc_sender: u32,
    audio_ssrc_receiver: u32,
    is_caller: bool,
) -> Result<CallSetup, String> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    let shutdown = Arc::new(RwLock::new(false));
    let (tx, rx, frame_rx) = create_media_channels();
    let MediaRxChannels {
        rtp_video_rx,
        rtp_audio_rx,
        rtcp_rx,
        sctp_rx,
    } = rx;
    let (demux_thread, mux_thread, rtp_send_tx, rtcp_send_tx, sctp_send_tx) = create_demux_mux(
        &rtp_transport,
        &tx,
        ssrc_receiver,
        audio_ssrc_receiver,
        Arc::clone(&shutdown),
    )?;
    let (sctp_manager, sctp_rx_ui) =
        init_sctp_block(&rtp_transport, sctp_rx, sctp_send_tx, is_caller, &logger);
    let mut pipeline = BidirectionalMediaPipeline::new(
        ssrc_sender,
        ssrc_receiver,
        audio_ssrc_sender,
        audio_ssrc_receiver,
        Arc::clone(&shutdown),
        Some(tx.stat_tx),
    );
    init_pipeline(&mut pipeline, &rtp_transport, is_caller)?;
    let is_muted = Arc::new(AtomicBool::new(false));
    let rx = MediaRxChannels {
        rtp_video_rx,
        rtp_audio_rx,
        rtcp_rx,
        sctp_rx: mpsc::channel().1,
    };
    start_pipeline_thread(
        pipeline,
        FrameFeeds {
            local: Some(tx.local_frame_tx),
            remote: tx.remote_frame_tx,
        },
        rx,
        rtp_send_tx,
        rtcp_send_tx,
        Arc::clone(&is_muted),
    );
    Ok(CallSetup {
        remote_frame_rx: frame_rx.remote_frame_rx,
        local_frame_rx: frame_rx.local_frame_rx,
        shutdown,
        stat_rx: Some(frame_rx.stat_rx),
        sctp_manager,
        sctp_rx: sctp_rx_ui,
        demux_thread,
        mux_thread,
        is_muted,
    })
}

/// Inicializar SCTP usando canales (sin socket propio)
fn init_sctp_shared_socket(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    udp_rx: Receiver<BorrowedBuffer>,
    udp_tx: Sender<Vec<u8>>,
) -> Result<(SctpManager, Receiver<UiEvent>), String> {
    let logger = SimpleLogger::new("SCTP_INIT", "videocall.log");
    logger.info(&format!(
        "[SCTP] Inicializando SCTP en socket compartido: local={}, remote={}",
        local_addr, remote_addr
    ));

    logger.info("[SCTP] Iniciando threads SCTP (writer, network)...");
    let (sctp_manager, ui_rx) =
        SctpManager::start_sctp_with_ui_channels(local_addr, remote_addr, udp_rx, udp_tx).map_err(
            |e| {
                logger.error(&format!("[SCTP] Error starting SCTP threads: {:?}", e));
                format!("Error starting SCTP: {:?}", e)
            },
        )?;

    logger.info(&format!(
        "[SCTP] SCTP inicializado - even_ids={}",
        sctp_manager.even_ids
    ));

    Ok((sctp_manager, ui_rx))
}
