// // src/ui/logic.rs
// // Lógica de comunicación con el Peer (servidor)
// // NO contiene estado de UI, solo operaciones del Peer

// use crate::ice_stun::{Component, agent::IceAgent, ice_transport::IceTransport};
// use crate::media_capture_n_encoding::videopipeline::{MediaPipelineSender, MediaPipelineReceiver};
// use crate::media_capture_n_encoding::framergb8::FrameRgb8;
// use crate::peer::errors::PeerError;
// use crate::peer::peer::Peer;
// use std::sync::mpsc::{self, Receiver};
// use std::sync::{Arc, RwLock};

// // ============================================================================
// // STRUCTS DE DATOS
// // ============================================================================

// /// Información de un usuario del servidor
// #[derive(Debug, Clone)]
// pub struct UserInfo {
//     pub id: u64,
//     pub name: String,
//     pub status: String,
// }

// /// Resultado del setup de una llamada
// pub struct CallSetup {
//     pub remote_frame_rx: Receiver<FrameRgb8>,
//     pub local_frame_rx: Receiver<FrameRgb8>,
//     pub sender_shutdown: Arc<RwLock<bool>>,
//     pub receiver_shutdown: Arc<RwLock<bool>>,
// }

// // ============================================================================
// // FUNCIONES DE LÓGICA DEL PEER
// // ============================================================================

// /// Conectar y hacer login
// pub fn login(
//     server_ip: &str,
//     server_port: u16,
//     username: &str,
//     password: &str,
// ) -> Result<(Arc<RwLock<Peer>>, u64), String> {
//     // Conectar
//     let mut peer = Peer::connect(server_ip, server_port, username)
//         .map_err(|e| format!("Error conectando: {:?}", e))?;
    
//     // Login
//     let user_id = peer.login(username, password)
//         .map_err(|e| format!("Error en login: {:?}", e))?;
    
//     println!("[Logic] Login exitoso - User ID: {}", user_id);
    
//     Ok((Arc::new(RwLock::new(peer)), user_id))
// }

// /// Conectar y registrar nuevo usuario
// pub fn register(
//     server_ip: &str,
//     server_port: u16,
//     username: &str,
//     password: &str,
// ) -> Result<(), String> {
//     // Conectar
//     let mut peer = Peer::connect(server_ip, server_port, username)
//         .map_err(|e| format!("Error conectando: {:?}", e))?;
    
//     // Registrar
//     peer.register(username, password)
//         .map_err(|e| format!("Error en registro: {:?}", e))?;
    
//     println!("[Logic] Registro exitoso");
    
//     Ok(())
// }

// /// Obtener lista de usuarios
// pub fn get_users(peer: Arc<RwLock<Peer>>) -> Result<Vec<UserInfo>, String> {
//     let mut peer_lock = peer.write()
//         .map_err(|e| format!("Lock error: {}", e))?;
    
//     let info = peer_lock.get_users()
//         .map_err(|e| format!("Error obteniendo usuarios: {:?}", e))?;

//     let mut users: Vec<UserInfo> = Vec::new();

//     for (id, (name, status)) in info.into_iter() {
//         let user = UserInfo {
//             id: id,
//             name: name.clone(),
//             status: status.clone(),
//         };
//         users.push(user);
//     }

//     Ok(users)
// }

// /// Iniciar llamada (caller)
// pub fn initiate_call(
//     peer: Arc<RwLock<Peer>>,
//     callee_id: u64,
// ) -> Result<CallSetup, String> {
//     println!("[Logic] LLamando al peer con id: {}", callee_id);
    
//     let mut agent = {
//         let mut peer_lock = peer.write()
//             .map_err(|e| format!("Lock error: {}", e))?;
//         peer_lock.start_videocall(callee_id)
//             .map_err(|e| format!("Error starting call: {:?}", e))?
//     };

//     let transports = {
//         let mut peer_lock = peer.write()
//             .map_err(|e| format!("Lock error: {}", e))?;
//         peer_lock.receive_answer_and_connect(&mut agent)
//             .map_err(|e| format!("Error conectando ICE: {:?}", e))?
//     };
    
//     let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)
//         .map_err(|e| format!("Error splitting transports: {:?}", e))?;
//     println!("[Logic] ✅ RTP y RTCP separados");
    
//     let (ssrc_sender, ssrc_receiver) = {
//         let peer_lock = peer.read()
//             .map_err(|e| format!("Lock error: {}", e))?;
        
//         let ssrcs_sender = peer_lock.get_ssrc_sender();
//         let ssrcs_receiver = peer_lock.get_ssrc_receiver();
        
//         if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
//             return Err("No SSRCs available".into());
//         }
        
//         (ssrcs_sender[0].id(), ssrcs_receiver[0].id())
//     };
    
//     let setup = setup_pipelines(
//         rtp_transport,
//         rtcp_transport,
//         ssrc_sender,
//         ssrc_receiver,
//         true,
//     )?;
    
//     Ok(setup)
// }

// /// Aceptar llamada (callee)
// pub fn accept_call(
//     peer: Arc<RwLock<Peer>>,
//     caller_id: u64,
// ) -> Result<CallSetup, String> {
//     println!("[Logic] Aceptando llamada de user_id: {}", caller_id);
    
//     // 1. Join videocall
//     println!("[Logic] Paso 1: join_videocall()");
//     let transports = {
//         let mut peer_lock = peer.write()
//             .map_err(|e| format!("Lock error: {}", e))?;
//         peer_lock.join_videocall(caller_id)
//             .map_err(|e| format!("Error joining call: {:?}", e))?
//     };
//     println!("[Logic] ✅ ICE conectado. Transports: {}", transports.len());
    
//     // 2. Split RTP/RTCP
//     println!("[Logic] Paso 2: split_rtp_rtcp()");
//     let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)
//         .map_err(|e| format!("Error splitting transports: {:?}", e))?;
//     println!("[Logic] ✅ RTP y RTCP separados");
    
//     // 3. Get SSRCs
//     println!("[Logic] Paso 3: get_ssrc_sender/receiver()");
//     let (ssrc_sender, ssrc_receiver) = {
//         let peer_lock = peer.read()
//             .map_err(|e| format!("Lock error: {}", e))?;
        
//         let ssrcs_sender = peer_lock.get_ssrc_sender();
//         let ssrcs_receiver = peer_lock.get_ssrc_receiver();
        
//         if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
//             return Err("No SSRCs available".into());
//         }
        
//         (ssrcs_sender[0].id(), ssrcs_receiver[0].id())
//     };
//     println!("[Logic] ✅ SSRCs obtenidos:");
//     println!("[Logic]    → Sender: {}", ssrc_sender);
//     println!("[Logic]    → Receiver: {}", ssrc_receiver);
    
//     // 4. Setup pipelines
//     println!("[Logic] Paso 4: setup_pipelines()");
//     let setup = setup_pipelines(
//         rtp_transport,
//         rtcp_transport,
//         ssrc_sender,
//         ssrc_receiver,
//         false, // is_client = false (callee)
//     )?;
//     println!("[Logic] ✅ Pipelines iniciados");
    
//     Ok(setup)
// }

// // ============================================================================
// // FUNCIONES HELPER PRIVADAS
// // ============================================================================

// /// Separar transports en RTP y RTCP
// fn split_rtp_rtcp(
//     transports: Vec<IceTransport>,
// ) -> Result<(IceTransport, IceTransport), PeerError> {
//     let mut rtp_transport = None;
//     let mut rtcp_transport = None;
    
//     for t in transports {
//         match t.component() {
//             Component::RTP => rtp_transport = Some(t),
//             Component::RTCP => rtcp_transport = Some(t),
//             _ => {}
//         }
//     }
    
//     let rtp = rtp_transport.ok_or_else(|| {
//         PeerError::SignalingError("No vino transport RTP desde el otro peer".into())
//     })?;
    
//     let rtcp = rtcp_transport.ok_or_else(|| {
//         PeerError::SignalingError("No vino transport RTCP desde el otro peer".into())
//     })?;
    
//     Ok((rtp, rtcp))
// }

// /// Generar claves DTLS dummy (TODO: usar DTLS handshake real)
// fn generate_dummy_dtls_keys() -> [u8; 60] {
//     let mut keys = [0u8; 60];
    
//     // Client key (16 bytes)
//     for i in 0..16 {
//         keys[i] = 0x10 + (i as u8);
//     }
    
//     // Server key (16 bytes)
//     for i in 0..16 {
//         keys[16 + i] = 0x20 + (i as u8);
//     }
    
//     // Client salt (14 bytes)
//     for i in 0..14 {
//         keys[32 + i] = 0x30 + (i as u8);
//     }
    
//     // Server salt (14 bytes)
//     for i in 0..14 {
//         keys[46 + i] = 0x40 + (i as u8);
//     }
    
//     keys
// }

// /// Setup de pipelines de video (sender y receiver)
// fn setup_pipelines(
//     rtp_transport: IceTransport,
//     rtcp_transport: IceTransport,
//     ssrc_sender: u32,
//     ssrc_receiver: u32,
//     is_client: bool,
// ) -> Result<CallSetup, String> {
//     let dtls_keys = generate_dummy_dtls_keys();
    
//     // ===== SENDER PIPELINE =====
//     println!("[Logic]   → Inicializando MediaPipelineSender");
//     let sender_shutdown = Arc::new(RwLock::new(false));
//     let mut sender_pipeline = MediaPipelineSender::new(
//         ssrc_sender,
//         rtp_transport.clone(),
//         rtcp_transport.clone()
//     );
    
//     sender_pipeline.initialize_srtp(&dtls_keys, is_client)
//         .map_err(|e| format!("Error initializing sender SRTP: {:?}", e))?;
    
//     sender_pipeline.start(sender_shutdown.clone())
//         .map_err(|e| format!("Error starting sender: {:?}", e))?;
//     println!("[Logic]   ✅ Sender pipeline iniciado");
    
//     // ===== RECEIVER PIPELINE =====
//     println!("[Logic]   → Inicializando MediaPipelineReceiver");
//     let receiver_shutdown = Arc::new(RwLock::new(false));
//     let (remote_frame_tx, remote_frame_rx) = mpsc::sync_channel(30);
    
//     let mut receiver_pipeline = MediaPipelineReceiver::new(
//         ssrc_receiver,
//         rtp_transport,
//         rtcp_transport
//     );
    
//     receiver_pipeline.initialize_srtp(&dtls_keys, is_client)
//         .map_err(|e| format!("Error initializing receiver SRTP: {:?}", e))?;
    
//     receiver_pipeline.start(remote_frame_tx, receiver_shutdown.clone())
//         .map_err(|e| format!("Error starting receiver: {:?}", e))?;
//     println!("[Logic]   ✅ Receiver pipeline iniciado");
    
//     // ===== LOCAL VIDEO FEED =====
//     // TODO: Implementar captura del feed local de la cámara
//     // Por ahora, crear un channel dummy
//     let (_local_frame_tx, local_frame_rx) = mpsc::sync_channel(30);
//     println!("[Logic]   ⚠️  Local feed: TODO (usando dummy)");
    
//     Ok(CallSetup {
//         remote_frame_rx,
//         local_frame_rx,
//         sender_shutdown,
//         receiver_shutdown,
//     })
// }