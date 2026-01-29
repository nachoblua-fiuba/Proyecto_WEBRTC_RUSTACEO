use crate::ice_stun::{Component, IceTransport};
use crate::logger::logger::SimpleLogger;
use crate::media_capture_n_encoding::framergb8::FrameRgb8;
use crate::media_capture_n_encoding::utils::{BorrowedBuffer, ConcurrentBufferPool, MessageType, ReaderDemultiplexerThread, UdpSocketSender, demultiplexing_function};
use crate::media_capture_n_encoding::videopipeline::BidirectionalMediaPipeline;
use crate::peer::errors::PeerError;
use crate::peer::peer_logic::Peer;
use crate::rtp::rtcp_stats::RtcpStats;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, RwLock};
use std::thread;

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
    pub demux_thread: ReaderDemultiplexerThread,
    pub mux_thread: UdpSocketSender,
}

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
            let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, true, &logger)?;
            
            // CAMBIO AQUI: Desempaquetar 4 valores
            let (v_send, v_recv, a_send, a_recv) = get_ssrcs(peer)?;
            
            // CAMBIO AQUI: Pasar los 4 valores
            let setup = setup_pipelines(
                rtp_transport,
                rtcp_transport,
                v_send,
                v_recv,
                a_send,
                a_recv,
                true,
            )?;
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
            // CORRECCIÓN AQUÍ:
            let transports = peer.join_videocall(caller_id).map_err(|e| {
                logger.error(&format!("Error uniéndose a llamada: {:?}", e));
                format!("Error joining call: {:?}", e)
            })?; 
            // Fin corrección

            let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, false, &logger)?;

            // CAMBIO AQUI: Desempaquetar 4 valores
            let (v_send, v_recv, a_send, a_recv) = get_ssrcs(peer)?;

            // CAMBIO AQUI: Pasar los 4 valores
            let setup = setup_pipelines(
                rtp_transport,
                rtcp_transport,
                v_send,
                v_recv,
                a_send,
                a_recv,
                false,
            )?;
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

pub fn send_timeout(peer: &mut Peer, caller_id: u64) -> Result<(), String> {
    let logger = SimpleLogger::new("TIMEOUT LOGIC", "videocall.log");
    let _ = peer.send_timeout(caller_id);
    logger.info("[Logic] Tiempo de espera finalizado");

    Ok(())
}

pub fn wait_for_incoming_call(peer: &mut Peer) -> Result<(u64, String), PeerError> {
    let (caller_id, caller_name) = peer.wait_for_incoming_call()?;

    Ok((caller_id, caller_name))
}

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

fn get_ssrcs(peer: &Peer) -> Result<(u32, u32, u32, u32), String> {
    let ssrcs_sender = peer.get_ssrc_sender();
    let ssrcs_receiver = peer.get_ssrc_receiver();
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        logger.error("No hay SSRCs disponibles");
        return Err("No SSRCs available".into());
    }
    // Asumimos orden: [0] es Video, [1] es Audio (según como los insertamos en create_media)
    // Si no hay audio en el SDP, usamos 0.
    let video_ssrc_sender = ssrcs_sender[0].id();
    let audio_ssrc_sender = if ssrcs_sender.len() > 1 { ssrcs_sender[1].id() } else { 0 };
    let video_ssrc_receiver = ssrcs_receiver[0].id();
    let audio_ssrc_receiver = if ssrcs_receiver.len() > 1 { ssrcs_receiver[1].id() } else { 0 };
    logger.info(&format!(
        "SSRCs: VidSend={} VidRecv={} AudSend={} AudRecv={}",
        video_ssrc_sender, video_ssrc_receiver, audio_ssrc_sender, audio_ssrc_receiver
    ));
    Ok((video_ssrc_sender, video_ssrc_receiver, audio_ssrc_sender, audio_ssrc_receiver))
}

/// Setup de pipelines de video (sender y receiver)
fn setup_pipelines(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    audio_ssrc_sender: u32,
    audio_ssrc_receiver: u32,
    is_caller: bool,
) -> Result<CallSetup, String> {
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");
    logger.info("[Logic] Configurando pipeline bidireccional de video...");

    // Shutdown lock compartido
    let shutdown = Arc::new(RwLock::new(false));

    // Canales para recibir frames del pipeline
    let (local_frame_tx, local_frame_rx) = mpsc::sync_channel(30);
    let (remote_frame_tx, remote_frame_rx) = mpsc::sync_channel(30);
    let (stat_tx, stat_rx) = mpsc::channel::<RtcpStats>();

    let (rtp_video_tx, rtp_video_rx) = mpsc::channel::<BorrowedBuffer>();
    let (rtp_audio_tx, rtp_audio_rx) = mpsc::channel::<BorrowedBuffer>();
    let (rtcp_tx, rtcp_rx) = mpsc::channel::<BorrowedBuffer>();
    
    let map = std::collections::HashMap::from([
        (MessageType::SRTP(ssrc_receiver), rtp_video_tx),         // Video separado
        (MessageType::SRTP(audio_ssrc_receiver), rtp_audio_tx),   // Audio separado
        (MessageType::SRTCP(ssrc_receiver), rtcp_tx),
    ]);

    // clonar sockets
    let rtp_send_socket = rtp_transport
        .socket()
        .try_clone()
        .map_err(|_| "fallo al clonar socket RTP send".to_string())?;
    let rtp_recv_socket = rtp_transport
        .socket()
        .try_clone()
        .map_err(|_| "fallo al clonar socket RTP recv".to_string())?;
    
    let buffer_pool = ConcurrentBufferPool::new(2048, 1000);
    let demux_thread = ReaderDemultiplexerThread::new(
        buffer_pool,
        map,
        demultiplexing_function,
        rtp_recv_socket,
    );


    let remote_rtp_addr = *rtp_transport.remote_addr();
    // Thread Multiplexadora
    let mux_thread = UdpSocketSender::new(
        rtp_send_socket,
        remote_rtp_addr,
    );

    let rtp_send_tx = mux_thread.request_sender();
    let rtcp_send_tx = mux_thread.request_sender();

    
    // Crear pipeline bidireccional
    let mut pipeline = BidirectionalMediaPipeline::new(
        ssrc_sender,
        ssrc_receiver,
        audio_ssrc_sender,   
        audio_ssrc_receiver,
        Arc::clone(&shutdown),
        Some(stat_tx),
    );

    // Exportar claves SRTP desde DTLS
    let keying_material = rtp_transport.get_srtp_keying_material().map_err(|e| {
        logger.error(&format!("Error exportando claves SRTP: {}", e));
        format!("Error exportando claves SRTP: {}", e)
    })?;

    pipeline
        .initialize_srtp(&keying_material, is_caller)
        .map_err(|e| {
            logger.error(&format!("Error inicializando SRTP: {:?}", e));
            format!("Error initializing SRTP: {:?}", e)
        })?;
    logger.info("[Logic] Claves SRTP inicializadas correctamente");

    // Clonar el transport RTP para usar el mismo socket en send y recv
    let rtp_transport_clone = rtp_transport.clone();

    // Iniciar el pipeline en un thread separado
    thread::spawn(move || {
        if let Err(e) = pipeline.start(
            rtp_transport,       // rtp_send_transport
            rtp_transport_clone, // rtp_recv_transport (mismo socket)
            rtcp_transport,
            Some(local_frame_tx), // feed_local
            remote_frame_tx,      // feed_remote
            rtp_video_rx,
            rtp_audio_rx,
            rtcp_rx,
            rtp_send_tx,
            rtcp_send_tx,
        ) {
            let logger = SimpleLogger::new("PIPELINE-THREAD", "videocall.log");
            logger.error(&format!("[PIPELINE-THREAD] Error: {:?}", e));
        }
    });
    logger.info("[Logic] Pipeline iniciado en thread separado");

    Ok(CallSetup {
        remote_frame_rx,
        local_frame_rx,
        shutdown,
        stat_rx: Some(stat_rx),
        demux_thread,
        mux_thread,

    })
}
