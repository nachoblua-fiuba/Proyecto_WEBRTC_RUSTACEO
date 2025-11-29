use crate::ice_stun::{Component, ice_transport::IceTransport};
use crate::media_capture_n_encoding::videopipeline::{MediaPipelineSender, MediaPipelineReceiver};
use crate::media_capture_n_encoding::framergb8::FrameRgb8;
use crate::peer::errors::PeerError;
use crate::peer::peer::Peer;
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
}

/// Conectar y hacer login
pub fn login(
    server_ip: &str,
    server_port: u16,
    username: &str,
    password: &str,
) -> Result<(Peer, u64), PeerError> {
    // Conectar
    let mut peer = Peer::connect(server_ip, server_port, username)?;
    println!("Conecta al logear");
    // Login
    let user_id = peer.login(username, password)?;
    println!("logra logear");
    
    Ok((peer, user_id))
}

/// Conectar y registrar nuevo usuario
pub fn register(
    server_ip: &str,
    server_port: u16,
    username: &str,
    password: &str,
) -> Result<(), PeerError> {
    // Conectar
    let mut peer = Peer::connect(server_ip, server_port, username)?;
    
    // Registrar
    peer.register(username, password)?;
    
    println!("[Logic] Registro exitoso");
    
    Ok(())
}

/// Obtener lista de usuarios
pub fn get_users(peer: &mut Peer) -> Result<(), PeerError> {
    let _info = peer.get_users()?;
    Ok(())
}

/// Iniciar llamada (caller)
pub fn initiate_call(
    peer: &mut Peer,
    callee_id: u64,
) -> Result<Option<CallSetup>, String> {
    let mut agent = peer.start_videocall(callee_id)
        .map_err(|e| format!("Error starting call: {:?}", e))?;
    
    let transports = peer.receive_answer_and_connect(&mut agent)
        .map_err(|e| format!("Error connecting ICE: {:?}", e))?;
    
    match transports {
        Some(transports) => {
            let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, true)?;
            let (ssrc_sender, ssrc_receiver) = get_ssrcs(peer)?;
            let setup = setup_pipelines(
                rtp_transport,
                rtcp_transport,
                ssrc_sender,
                ssrc_receiver,
                true,
            )?;
            Ok(Some(setup))
        }
        None => Ok(None)
    }
}

/// Aceptar llamada (callee)
pub fn accept_call(
    peer: &mut Peer,
    caller_id: u64,
) -> Result<Option<CallSetup>, String> {
    let transports = peer.join_videocall(caller_id)
        .map_err(|e| format!("Error joining call: {:?}", e))?;
    
    let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, false)?;
    
    let (ssrc_sender, ssrc_receiver) = get_ssrcs(peer)?;
    
    let setup = setup_pipelines(
        rtp_transport,
        rtcp_transport,
        ssrc_sender,
        ssrc_receiver,
        false,
    )?;
    
    Ok(Some(setup))
}

pub fn reject_call(
    peer: &mut Peer,
    caller_id: u64,
) -> Result<(), String> {
    let _ = peer.reject_call(caller_id);
    
    Ok(())
}

pub fn wait_for_incoming_call(peer: &mut Peer) -> Result<(u64, String), PeerError> {
    let (caller_id, caller_name) = peer.wait_for_incoming_call()?;
    
    Ok((caller_id, caller_name))
}

pub fn hangup(peer: &mut Peer) -> Result<(), PeerError> {
    println!("[Logic] Colgando...");
    
    peer.hangup()?;
    
    println!("[Logic] ✅ Llamada terminada");
    Ok(())
}

/// Separar transports en RTP y RTCP
fn split_rtp_rtcp(
    transports: Vec<IceTransport>,
) -> Result<(IceTransport, IceTransport), String> {
    let mut rtp_transport = None;
    let mut rtcp_transport = None;
    
    for t in transports {
        match t.component() {
            Component::RTP => rtp_transport = Some(t),
            Component::RTCP => rtcp_transport = Some(t),
        }
    }
    
    let rtp = rtp_transport
        .ok_or_else(|| "No vino transport RTP desde el otro peer".to_string())?;
    
    let rtcp = rtcp_transport
        .ok_or_else(|| "No vino transport RTCP desde el otro peer".to_string())?;
    
    Ok((rtp, rtcp))
}

fn setup_secure_transports(
    transports: Vec<IceTransport>,
    is_caller: bool,
) -> Result<(IceTransport, IceTransport), String> {
    
    let (mut rtp_transport, mut rtcp_transport) = split_rtp_rtcp(transports)?;
    
    rtp_transport.init_dtls_with_role(is_caller)
        .map_err(|e| format!("DTLS RTP init failed: {}", e))?;
    rtcp_transport.init_dtls_with_role(is_caller)
        .map_err(|e| format!("DTLS RTCP init failed: {}", e))?;
    
    rtp_transport.connect_dtls()
        .map_err(|e| format!("DTLS RTP handshake failed: {}", e))?;
    rtcp_transport.connect_dtls()
        .map_err(|e| format!("DTLS RTCP handshake failed: {}", e))?;
    
    Ok((rtp_transport, rtcp_transport))
}

fn get_ssrcs(peer: &Peer) -> Result<(u32, u32), String> {
    let ssrcs_sender = peer.get_ssrc_sender();
    let ssrcs_receiver = peer.get_ssrc_receiver();
    
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        return Err("No SSRCs available".into());
    }
    
    let ssrc_sender = ssrcs_sender[0].id();
    let ssrc_receiver = ssrcs_receiver[0].id();
    
    println!("[Logic] → SSRCs: sender={}, receiver={}", ssrc_sender, ssrc_receiver);
    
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
    println!("[Logic] → Configurando pipelines de video...");
    
    // Shutdown lock compartido
    let shutdown = Arc::new(RwLock::new(false));
    
    // ===== SENDER PIPELINE =====
    let mut sender_pipeline = MediaPipelineSender::new(
        ssrc_sender,
        ssrc_receiver,
        Arc::clone(&shutdown)
    );
    
    // Exportar claves SRTP desde DTLS
    let keying_material = rtp_transport.get_srtp_keying_material()
        .map_err(|e| format!("Error exportando claves SRTP: {}", e))?;
    
    sender_pipeline.initialize_srtp(&keying_material, is_caller)
        .map_err(|e| format!("Error initializing sender SRTP: {:?}", e))?;
    
    // ===== RECEIVER PIPELINE =====
    let mut receiver_pipeline = MediaPipelineReceiver::new(
        ssrc_sender,
        ssrc_receiver,
        Arc::clone(&shutdown)
    );
    
    receiver_pipeline.initialize_srtp(&keying_material, is_caller)
        .map_err(|e| format!("Error initializing receiver SRTP: {:?}", e))?;
    
    println!("[Logic] ✅ SRTP inicializado");
    
    // ===== CANALES DE VIDEO =====
    let (remote_frame_tx, remote_frame_rx) = mpsc::sync_channel(30);
    let (local_frame_tx, local_frame_rx) = mpsc::sync_channel(30);
    
    // ===== INICIAR THREADS =====
    
    // Sender thread
    {
        let rtp_send = rtp_transport.clone();
        let rtcp_send = rtcp_transport.clone();
        
        thread::spawn(move || {
            if let Err(e) = sender_pipeline.start(rtp_send, rtcp_send, Some(local_frame_tx)) {
                eprintln!("[SENDER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    // Receiver thread
    {
        thread::spawn(move || {
            if let Err(e) = receiver_pipeline.start(rtp_transport, rtcp_transport, remote_frame_tx) {
                eprintln!("[RECEIVER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    println!("[Logic] ✅ Pipelines iniciados");
    
    Ok(CallSetup {
        remote_frame_rx,
        local_frame_rx,
        shutdown,
    })
}