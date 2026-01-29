use crate::ice_stun::{Component, IceTransport};
use crate::logger::logger::SimpleLogger;
use crate::media_capture_n_encoding::framergb8::FrameRgb8;
use crate::media_capture_n_encoding::videopipeline::BidirectionalMediaPipeline;
use crate::peer::errors::PeerError;
use crate::peer::peer_logic::Peer;
use crate::rtp::rtcp_stats::RtcpStats;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, RwLock};
use std::thread;
use std::net::{UdpSocket, SocketAddr};
use crate::ui::file_transfer_logic::SctpManager;
use crate::sctp::file_transfer_message::UiEvent;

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
    pub sctp_rx_reader: Option<Receiver<UiEvent>>,
    pub sctp_rx_writer: Option<Receiver<UiEvent>>,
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
    let _info = peer.get_users()?;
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
            let (rtp_transport, rtcp_transport) =
                setup_secure_transports(transports, true, &logger)?;
            let (ssrc_sender, ssrc_receiver) = get_ssrcs(peer)?;
            let setup = setup_pipelines(
                rtp_transport,
                rtcp_transport,
                ssrc_sender,
                ssrc_receiver,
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
            let transports = peer.join_videocall(caller_id).map_err(|e| {
                logger.error(&format!("Error uniéndose a llamada: {:?}", e));
                format!("Error joining call: {:?}", e)
            })?;

            let (rtp_transport, rtcp_transport) =
                setup_secure_transports(transports, false, &logger)?;

            let (ssrc_sender, ssrc_receiver) = get_ssrcs(peer)?;

            let setup = setup_pipelines(
                rtp_transport,
                rtcp_transport,
                ssrc_sender,
                ssrc_receiver,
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
    logger.info(&format!("[Logic] Tiempo de espera finalizado"));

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

fn get_ssrcs(peer: &Peer) -> Result<(u32, u32), String> {
    let ssrcs_sender = peer.get_ssrc_sender();
    let ssrcs_receiver = peer.get_ssrc_receiver();
    let logger = SimpleLogger::new("CALL_LOGIC", "videocall.log");

    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        logger.error("No hay SSRCs disponibles");
        return Err("No SSRCs available".into());
    }

    let ssrc_sender = ssrcs_sender[0].id();
    let ssrc_receiver = ssrcs_receiver[0].id();
    logger.info(&format!(
        "SSRCs obtenidos: sender={}, receiver={}",
        ssrc_sender, ssrc_receiver
    ));

    Ok((ssrc_sender, ssrc_receiver))
}

/// Setup de pipelines de video (sender y receiver)
fn setup_pipelines(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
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
    
    // Inicializar SCTP para transferencia de archivos
    let (sctp_manager, sctp_rx_reader, sctp_rx_writer) = {
        // Obtener IPs del ICE transport (pero NO los puertos)
        let remote_ip = rtp_transport.remote_addr().ip();
        let local_ip = match rtp_transport.socket().local_addr() {
            Ok(addr) => addr.ip(),
            Err(e) => {
                logger.error(&format!("[SCTP] Error obteniendo dirección local: {}", e));
                // Fallback a cualquier IP disponible
                std::net::IpAddr::V4(std::net::Ipv4Addr::new(0, 0, 0, 0))
            }
        };
        
        // Usar puertos fijos y diferentes para SCTP
        // Estos NO deben conflictuar con RTP/RTCP (que usan puertos dinámicos)
        let local_sctp_port = if is_caller { 9001 } else { 9002 };
        let remote_sctp_port = if is_caller { 9002 } else { 9001 };
        
        let local_addr = SocketAddr::new(local_ip, local_sctp_port);
        let remote_addr = SocketAddr::new(remote_ip, remote_sctp_port);
        
        logger.info(&format!("[SCTP] Usando direcciones: local={}, remote={}", local_addr, remote_addr));
        
        match init_sctp_for_call(local_addr, remote_addr) {
            Ok((manager, rx_reader, rx_writer)) => {
                logger.info("[SCTP] SCTP inicializado exitosamente");
                (Some(manager), Some(rx_reader), Some(rx_writer))
            }
            Err(e) => {
                logger.error(&format!("[SCTP] Error inicializando SCTP: {}", e));
                (None, None, None)
            }
        }
    };

    // Crear pipeline bidireccional
    let mut pipeline = BidirectionalMediaPipeline::new(
        ssrc_sender,
        ssrc_receiver,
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
        sctp_manager,
        sctp_rx_reader,
        sctp_rx_writer,
    })
}

/// Iniciar UDP loop para SCTP
fn udp_loop(
    socket: UdpSocket,
    remote_addr: SocketAddr,
    udp_to_sctp_tx: Sender<Vec<u8>>,
    sctp_to_udp_rx: Receiver<Vec<u8>>,
) {
    let logger = SimpleLogger::new("UDP_LOOP", "videocall.log");
    let mut buf = vec![0u8; 64 * 1024];
    logger.info("[UDP_LOOP] Iniciado");
    
    loop {
        // Intentar recibir datos UDP
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                eprintln!("📥 [UDP_LOOP] Recibidos {} bytes desde {}", n, from);
                logger.debug(&format!("[UDP_LOOP] Recibidos {} bytes UDP", n));
                if udp_to_sctp_tx.send(buf[..n].to_vec()).is_err() {
                    logger.error("[UDP_LOOP] Canal UDP->SCTP cerrado, terminando");
                    break;
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // No hay datos disponibles, continuar
            }
            Err(e) => {
                logger.error(&format!("[UDP_LOOP] Error recv: {:?}", e));
                break;
            }
        }
        
        // Intentar enviar datos desde SCTP
        match sctp_to_udp_rx.try_recv() {
            Ok(bytes) => {
                eprintln!("📤 [UDP_LOOP] Enviando {} bytes a {}", bytes.len(), remote_addr);
                if let Err(e) = socket.send_to(&bytes, remote_addr) {
                    eprintln!("🔴 [UDP_LOOP] Error send: {:?}", e);
                    logger.error(&format!("[UDP_LOOP] Error send: {:?}", e));
                } else {
                    eprintln!("✅ [UDP_LOOP] Enviado exitosamente");
                }
            }
            Err(mpsc::TryRecvError::Empty) => {
                // No hay datos para enviar, continuar
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                logger.error("[UDP_LOOP] Canal SCTP->UDP cerrado, terminando");
                break;
            }
        }
        
        // Pequeño sleep para no saturar el CPU
        std::thread::sleep(std::time::Duration::from_micros(100));
    }
    
    logger.info("[UDP_LOOP] Terminado");
}

/// Iniciar UDP loop para SCTP en thread separado
pub fn start_udp_loop_for_sctp(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
) -> Result<(Receiver<Vec<u8>>, Sender<Vec<u8>>), String> {
    let socket = UdpSocket::bind(local_addr)
        .map_err(|e| format!("Error binding UDP for SCTP: {:?}", e))?;
    socket.set_nonblocking(true)
        .map_err(|e| format!("Error setting nonblocking: {:?}", e))?;
    
    let (udp_to_sctp_tx, udp_to_sctp_rx) = mpsc::channel::<Vec<u8>>();
    let (sctp_to_udp_tx, sctp_to_udp_rx) = mpsc::channel::<Vec<u8>>();
    
    thread::spawn(move || {
        udp_loop(
            socket,
            remote_addr,
            udp_to_sctp_tx,
            sctp_to_udp_rx,
        );
    });
    
    Ok((udp_to_sctp_rx, sctp_to_udp_tx))
}

/// Inicializar SCTP completamente y retornar canales conectados
pub fn init_sctp_for_call(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
) -> Result<(SctpManager, Receiver<UiEvent>, Receiver<UiEvent>), String> {
    let logger = SimpleLogger::new("SCTP_INIT", "videocall.log");
    logger.info(&format!("[SCTP] Inicializando SCTP: local={}, remote={}", local_addr, remote_addr));
    
    // 1. Crear UDP loop
    logger.info(&format!("[SCTP] Intentando bind en {}", local_addr));
    let (udp_rx, udp_tx) = start_udp_loop_for_sctp(local_addr, remote_addr)
        .map_err(|e| {
            logger.error(&format!("[SCTP] Error en UDP loop: {}", e));
            e
        })?;
    
    logger.info("[SCTP] UDP loop iniciado correctamente");
    
    // 2. Iniciar SCTP con canales UI nuevos
    logger.info("[SCTP] Iniciando threads SCTP (reader, writer, network)...");
    let (ui_tx_to_reader, ui_rx_from_reader, ui_tx_to_writer, ui_rx_from_writer) = 
        SctpManager::start_sctp_with_ui_channels(
            local_addr,
            remote_addr,
            udp_rx,
            udp_tx,
        ).map_err(|e| {
            logger.error(&format!("[SCTP] Error starting SCTP threads: {:?}", e));
            format!("Error starting SCTP: {:?}", e)
        })?;
    
    // 3. Crear SctpManager con los senders correctos
    let sctp_manager = SctpManager {
        ui_tx_reader: ui_tx_to_reader,
        ui_tx_writer: ui_tx_to_writer,
    };
    
    logger.info("[SCTP] SCTP inicializado exitosamente, todos los threads están corriendo");
    
    Ok((sctp_manager, ui_rx_from_reader, ui_rx_from_writer))
}