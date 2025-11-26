// src/bin/test_camara.rs
// Test de videollamada BIDIRECCIONAL con visualización y monitoreo de usuarios
// Actualizado para usar MediaPipelineSender y MediaPipelineReceiver
use roomrtc::peer::errors::PeerError;  // ← AGREGADO
use roomrtc::ice_stun::ice_transport::IceTransport;  // ← AGREGADO
use roomrtc::ice_stun::component::Component;  // ← AGREGADO
use roomrtc::peer::peer::Peer;
use roomrtc::media_capture_n_encoding::videopipeline::{MediaPipelineSender, MediaPipelineReceiver};
use roomrtc::media_capture_n_encoding::framergb8::FrameRgb8;
use opencv::highgui;

use std::thread;
use std::time::{Duration, Instant};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex, RwLock};
use std::collections::HashMap;

// Estructura para representar el estado de un usuario
#[derive(Clone, Debug)]
struct UserInfo {
    id: u64,
    name: String,
    status: String,
    last_seen: Instant,
}

// Monitor de usuarios que actualiza el estado periódicamente
struct UserMonitor {
    users: Arc<Mutex<HashMap<u64, UserInfo>>>,
    stop_signal: Arc<Mutex<bool>>,
}

impl UserMonitor {
    fn new() -> Self {
        UserMonitor {
            users: Arc::new(Mutex::new(HashMap::new())),
            stop_signal: Arc::new(Mutex::new(false)),
        }
    }

    fn start(&self, peer: Arc<Mutex<Peer>>, update_interval: Duration) {
        let users = Arc::clone(&self.users);
        let stop_signal = Arc::clone(&self.stop_signal);

        thread::spawn(move || {
            println!("🔍 Monitor de usuarios iniciado");
            
            loop {
                if *stop_signal.lock().unwrap() {
                    println!("🔍 Monitor de usuarios detenido");
                    break;
                }

                if let Ok(mut peer_guard) = peer.lock() {
                    match peer_guard.get_users() {
                        Ok(user_list) => {
                            let mut users_guard = users.lock().unwrap();
                            let now = Instant::now();
                            
                            let mut new_users = Vec::new();
                            let mut changed_users = Vec::new();
                            
                            for (id, (name, status)) in user_list.iter() {
                                let user_info = UserInfo {
                                    id: *id,
                                    name: name.clone(),
                                    status: status.clone(),
                                    last_seen: now,
                                };
                                
                                if let Some(existing) = users_guard.get(id) {
                                    if existing.status != *status {
                                        changed_users.push((name.clone(), existing.status.clone(), status.clone()));
                                    }
                                } else {
                                    new_users.push(name.clone());
                                }
                                
                                users_guard.insert(*id, user_info);
                            }
                            
                            for name in new_users {
                                println!("👤 ✨ Usuario conectado: {}", name);
                            }
                            
                            for (name, old_status, new_status) in changed_users {
                                println!("👤 🔄 {} cambió: {} → {}", name, old_status, new_status);
                            }
                        }
                        Err(e) => {
                            eprintln!("⚠️  Error al obtener usuarios: {}", e);
                        }
                    }
                }

                thread::sleep(update_interval);
            }
        });
    }

    fn stop(&self) {
        *self.stop_signal.lock().unwrap() = true;
    }

    fn print_current_users(&self) {
        let users = self.users.lock().unwrap();
        
        if users.is_empty() {
            println!("👥 No hay otros usuarios conectados");
            return;
        }
        
        println!("👥 Usuarios conectados ({}):", users.len());
        for user in users.values() {
            println!("   • {} (ID: {}) - Estado: {}", 
                user.name, user.id, user.status);
        }
    }
}

fn main() {
    println!("=== Test Videollamada BIDIRECCIONAL con Monitor de Usuarios ===\n");
    println!("Necesitas ejecutar en DOS terminales:\n");
    println!("  Terminal 1: cargo run --bin test_camara -- callee");
    println!("  Terminal 2: cargo run --bin test_camara -- caller\n");

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: {} [caller|callee]", args[0]);
        std::process::exit(1);
    }

    let mode = &args[1];
    
    match mode.as_str() {
        "caller" => run_caller(),
        "callee" => run_callee(),
        _ => {
            eprintln!("Modo debe ser 'caller' o 'callee'");
            std::process::exit(1);
        }
    }
}

fn run_caller() {
    println!("=== CALLER (Alice) - BIDIRECCIONAL ===\n");
    
    match caller_flow() {
        Ok(_) => println!("\n✅ Caller completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn caller_flow() -> Result<(), String> {
    // 1. Conectar y autenticar
    println!("1. Conectando como Alice...");
    let mut alice = Peer::connect("192.168.10.91", 9000, "alice")
        .map_err(|e| format!("Error conectando: {}", e))?;

    println!("2. Intentando registro...");
    match alice.register("alice", "pass123") {
        Ok(_) => println!("   ✅ Registro exitoso"),
        Err(e) => {
            eprintln!("   ❌ Error en registro: {}", e);
            return Err(format!("Error en register: {}", e));
        }
    }

    println!("Paso Register");

    let alice_id = alice.login("alice", "pass123")
        .map_err(|e| format!("Error en login: {}", e))?;
    println!("   ✅ Alice conectada (ID: {})\n", alice_id);

    // 2. Iniciar monitor de usuarios
    println!("2. Iniciando monitor de usuarios...");
    let monitor = UserMonitor::new();
    let alice_mutex = Arc::new(Mutex::new(alice));
    monitor.start(Arc::clone(&alice_mutex), Duration::from_secs(2));
    println!("   ✅ Monitor activo (actualizando cada 2 segundos)\n");

    // 3. Esperar a que Bob se conecte
    println!("3. Esperando a que Bob se conecte...");
    thread::sleep(Duration::from_secs(1));
    
    let bob_id = loop {
        thread::sleep(Duration::from_secs(2));
        monitor.print_current_users();
        
        let mut alice_guard = alice_mutex.lock().unwrap();
        let users = alice_guard.get_users()
            .map_err(|e| format!("Error obteniendo usuarios: {}", e))?;
        
        if let Some((id, _)) = users.iter().find(|(_, (name, _))| name == "bob") {
            println!("   ✅ Bob detectado (ID: {})\n", id);
            break *id;
        }
        println!("   ⏳ Esperando...");
        drop(alice_guard);
    };

    // 4. Iniciar llamada e ICE
    println!("4. Iniciando llamada a Bob...");
    let mut alice_guard = alice_mutex.lock().unwrap();
    let mut agent = alice_guard.start_videocall(bob_id)
        .map_err(|e| format!("Error iniciando llamada: {}", e))?;
    println!("   ✅ Call enviado");
    
    println!("5. Esperando reply de Bob y conectando ICE...");
    let transports = alice_guard.receive_answer_and_connect(&mut agent)
        .map_err(|e| format!("Error conectando ICE: {}", e))?;
    println!("   ✅ ICE conectado. Transports: {}\n", transports.len());

    // 5. Separar RTP y RTCP
    println!("6. Configurando transports RTP/RTCP...");

    let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, true)?;
    //let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;
    
    let rtp_local = rtp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTP: {}", e))?;
    let rtcp_local = rtcp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTCP: {}", e))?;
    
    println!("   ✅ RTP local:  {}", rtp_local);
    println!("   ✅ RTP remoto: {}", rtp_transport.remote_addr());
    println!("   ✅ RTCP local: {}", rtcp_local);
    println!("   ✅ RTCP remoto: {}\n", rtcp_transport.remote_addr());

    // 6. Obtener SSRCs
    let ssrcs_sender = alice_guard.get_ssrc_sender();
    let ssrcs_receiver = alice_guard.get_ssrc_receiver();
    
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        return Err("No hay SSRCs disponibles".into());
    }
    
    let ssrc_sender = ssrcs_sender[0].id();
    let ssrc_receiver = ssrcs_receiver[0].id();
    
    println!("7. SSRCs configurados:");
    println!("   → Local (envío): {}", ssrc_sender);
    println!("   → Remoto (recibo): {}\n", ssrc_receiver);

    drop(alice_guard);

    // 7. Crear pipelines de video (sender y receiver separados)
    println!("8. Iniciando pipeline de video BIDIRECCIONAL...");
    
    // Shutdown locks compartidos
    let shutdown_lock = Arc::new(RwLock::new(false));
    
    // Crear sender y receiver
    let mut sender = MediaPipelineSender::new(ssrc_sender, ssrc_receiver, Arc::clone(&shutdown_lock));
    let mut receiver = MediaPipelineReceiver::new(ssrc_sender, ssrc_receiver, Arc::clone(&shutdown_lock));
    
    let keying_material = rtp_transport.get_srtp_keying_material()
        .map_err(|e| format!("Error exportando claves SRTP: {}", e))?;
    
    sender.initialize_srtp(&keying_material, true)
        .map_err(|e| format!("Error inicializando SRTP sender: {:?}", e))?;
    receiver.initialize_srtp(&keying_material, true)
        .map_err(|e| format!("Error inicializando SRTP receiver: {:?}", e))?;
    println!("SRTP inicializado con claves DTLS");
    
    // Canal para recibir frames del video remoto
    let (frame_tx, frame_rx) = sync_channel::<FrameRgb8>(5);
    
    // Iniciar sender en thread separado
    println!("   → Iniciando sender (thread separado)...");
    {
        let rtp_send = rtp_transport.clone();
        let rtcp_send = rtcp_transport.clone();
        
        thread::spawn(move || {
            if let Err(e) = sender.start(rtp_send, rtcp_send, None) {
                eprintln!("[SENDER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    // Iniciar receiver en thread separado
    println!("   → Iniciando receiver (thread separado)...");
    {
        thread::spawn(move || {
            if let Err(e) = receiver.start(rtp_transport, rtcp_transport, frame_tx) {
                eprintln!("[RECEIVER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    thread::sleep(Duration::from_millis(500));
    println!("   ✅ Pipeline activo (bidireccional)\n");

    // 8. Mantener la llamada activa y monitorear
    println!("9. Videollamada en progreso (enviando y recibiendo)...");
    println!("   Presiona ESC o 'q' en la ventana para terminar");
    println!("   El monitor de usuarios continuará actualizando en segundo plano\n");
    
    let mut frame_count = 0;
    let start = Instant::now();
    let mut last_status_print = Instant::now();
    
    loop {
        match frame_rx.try_recv() {
            Ok(frame) => {
                frame_count += 1;
                let _ = frame.display_opencv("Alice - Video de Bob");
                
                if frame_count == 1 {
                    println!("   ✅ PRIMER FRAME: {}x{}, {} bytes", 
                            frame.width(), frame.height(), frame.data().len());
                }
                
                if frame_count % 30 == 0 {
                    let elapsed = start.elapsed().as_secs();
                    let fps = if elapsed > 0 { 
                        frame_count as f64 / elapsed as f64 
                    } else { 
                        0.0 
                    };
                    println!("   📹 Frames recibidos: {} (FPS: {:.1})", frame_count, fps);
                }
            }
            Err(_) => {}
        }

        if last_status_print.elapsed().as_secs() >= 10 {
            println!("\n📊 === Estado actual ===");
            monitor.print_current_users();
            println!("   📹 Frames totales: {}", frame_count);
            println!("========================\n");
            last_status_print = Instant::now();
        }

        if let Ok(key) = highgui::wait_key(1) {
            if key == 27 || key == 113 {
                println!("\n   ⚠️  Salida por teclado");
                break;
            }
        }
        
        thread::sleep(Duration::from_millis(33));
        
        if start.elapsed().as_secs() > 60 {
            println!("\n   ⏱️  Test de 60 segundos completado");
            println!("   📊 Total frames recibidos: {}", frame_count);
            break;
        }
    }

    // 9. Detener monitor
    monitor.stop();
    thread::sleep(Duration::from_millis(200));

    // 10. Shutdown
    println!("\n10. Finalizando llamada...");
    if let Ok(mut lock) = shutdown_lock.write() {
        *lock = true;
    }
    thread::sleep(Duration::from_millis(500));
    
    let mut alice_guard = alice_mutex.lock().unwrap();
    alice_guard.hangup()
        .map_err(|e| format!("Error en hangup: {}", e))?;
    println!("   ✅ Llamada terminada");

    Ok(())
}

fn run_callee() {
    println!("=== CALLEE (Bob) - BIDIRECCIONAL ===\n");
    
    match callee_flow() {
        Ok(_) => println!("\n✅ Callee completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn callee_flow() -> Result<(), String> {
    // 1. Conectar y autenticar
    println!("1. Conectando como Bob...");
    let mut bob = Peer::connect("192.168.10.91", 9000, "bob")
        .map_err(|e| format!("Error conectando: {}", e))?;
    let _ = bob.register("bob", "pass456");
    let bob_id = bob.login("bob", "pass456")
        .map_err(|e| format!("Error en login: {}", e))?;
    println!("   ✅ Bob conectado (ID: {})\n", bob_id);

    // 2. Iniciar monitor de usuarios
    println!("2. Iniciando monitor de usuarios...");
    let monitor = UserMonitor::new();
    let bob_mutex = Arc::new(Mutex::new(bob));
    monitor.start(Arc::clone(&bob_mutex), Duration::from_secs(2));
    println!("   ✅ Monitor activo (actualizando cada 2 segundos)\n");

    thread::sleep(Duration::from_secs(1));
    monitor.print_current_users();

    // 3. Esperar llamada
    println!("\n3. Esperando llamada entrante...");
    let (caller_id, caller_name) = {
        let mut bob_guard = bob_mutex.lock().unwrap();
        bob_guard.wait_for_incoming_call()
            .map_err(|e| format!("Error esperando llamada: {}", e))?
    };
    println!("   ✅ Llamada de {} (ID: {})\n", caller_name, caller_id);

    // 4. Aceptar llamada
    println!("4. Aceptando llamada y conectando ICE...");
    let transports = {
        let mut bob_guard = bob_mutex.lock().unwrap();
        bob_guard.join_videocall(caller_id)
            .map_err(|e| format!("Error aceptando llamada: {}", e))?
    };
    println!("   ✅ ICE conectado. Transports: {}\n", transports.len());

    // 5. Separar RTP y RTCP
    println!("5. Configurando transports RTP/RTCP...");
    let (rtp_transport, rtcp_transport) = setup_secure_transports(transports, false)?;

    //let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;
    
    let rtp_local = rtp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTP: {}", e))?;
    let rtcp_local = rtcp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTCP: {}", e))?;
    
    println!("   ✅ RTP local:  {}", rtp_local);
    println!("   ✅ RTP remoto: {}", rtp_transport.remote_addr());
    println!("   ✅ RTCP local: {}", rtcp_local);
    println!("   ✅ RTCP remoto: {}\n", rtcp_transport.remote_addr());

    // 6. Obtener SSRCs
    let (ssrc_sender, ssrc_receiver) = {
        let bob_guard = bob_mutex.lock().unwrap();
        let ssrcs_sender = bob_guard.get_ssrc_sender();
        let ssrcs_receiver = bob_guard.get_ssrc_receiver();
        
        if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
            return Err("No hay SSRCs disponibles".into());
        }
        
        (ssrcs_sender[0].id(), ssrcs_receiver[0].id())
    };
    
    println!("6. SSRCs configurados:");
    println!("   → Local (envío): {}", ssrc_sender);
    println!("   → Remoto (recibo): {}\n", ssrc_receiver);

    // 7. Crear pipelines de video
    println!("7. Iniciando pipeline de video BIDIRECCIONAL...");
    
    let shutdown_lock = Arc::new(RwLock::new(false));
    
    let mut sender = MediaPipelineSender::new(ssrc_sender, ssrc_receiver, Arc::clone(&shutdown_lock));
    let mut receiver = MediaPipelineReceiver::new(ssrc_sender, ssrc_receiver, Arc::clone(&shutdown_lock));
    
    let keying_material = rtp_transport.get_srtp_keying_material()
        .map_err(|e| format!("Error exportando claves SRTP: {}", e))?;
    
    sender.initialize_srtp(&keying_material, false)
        .map_err(|e| format!("Error inicializando SRTP sender: {:?}", e))?;
    receiver.initialize_srtp(&keying_material, false)
        .map_err(|e| format!("Error inicializando SRTP receiver: {:?}", e))?;
    println!("SRTP inicializado con claves DTLS");
    
    let (frame_tx, frame_rx) = sync_channel::<FrameRgb8>(5);
    
    println!("   → Iniciando sender (thread separado)...");
    {
        let rtp_send = rtp_transport.clone();
        let rtcp_send = rtcp_transport.clone();
        
        thread::spawn(move || {
            if let Err(e) = sender.start(rtp_send, rtcp_send, None) {
                eprintln!("[SENDER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    println!("   → Iniciando receiver (thread separado)...");
    {
        thread::spawn(move || {
            if let Err(e) = receiver.start(rtp_transport, rtcp_transport, frame_tx) {
                eprintln!("[RECEIVER-THREAD] Error: {:?}", e);
            }
        });
    }
    
    thread::sleep(Duration::from_millis(500));
    println!("   ✅ Pipeline activo (bidireccional)\n");

    // 8. Mantener la llamada activa
    println!("8. Videollamada en progreso (enviando y recibiendo)...");
    println!("   Presiona ESC o 'q' en la ventana para terminar");
    println!("   El monitor de usuarios continuará actualizando en segundo plano\n");
    
    let mut frame_count = 0;
    let start = Instant::now();
    let mut last_status_print = Instant::now();
    
    loop {
        match frame_rx.try_recv() {
            Ok(frame) => {
                frame_count += 1;
                let _ = frame.display_opencv("Bob - Video de Alice");
                
                if frame_count == 1 {
                    println!("   ✅ PRIMER FRAME: {}x{}, {} bytes", 
                            frame.width(), frame.height(), frame.data().len());
                }
                
                if frame_count % 30 == 0 {
                    let elapsed = start.elapsed().as_secs();
                    let fps = if elapsed > 0 { 
                        frame_count as f64 / elapsed as f64 
                    } else { 
                        0.0 
                    };
                    println!("   📹 Frames recibidos: {} (FPS: {:.1})", frame_count, fps);
                }
            }
            Err(_) => {}
        }
        
        if last_status_print.elapsed().as_secs() >= 10 {
            println!("\n📊 === Estado actual ===");
            monitor.print_current_users();
            println!("   📹 Frames totales: {}", frame_count);
            println!("========================\n");
            last_status_print = Instant::now();
        }

        if let Ok(key) = highgui::wait_key(1) {
            if key == 27 || key == 113 {
                println!("\n   ⚠️  Salida por teclado");
                break;
            }
        }
        
        thread::sleep(Duration::from_millis(33));
        
        if start.elapsed().as_secs() > 60 {
            println!("\n   ⏱️  Test de 60 segundos completado");
            println!("   📊 Total frames recibidos: {}", frame_count);
            break;
        }
    }

    // 9. Detener monitor
    monitor.stop();
    thread::sleep(Duration::from_millis(200));

    // 10. Shutdown
    println!("\n9. Finalizando llamada...");
    if let Ok(mut lock) = shutdown_lock.write() {
        *lock = true;
    }
    thread::sleep(Duration::from_millis(500));
    
    let mut bob_guard = bob_mutex.lock().unwrap();
    bob_guard.hangup()
        .map_err(|e| format!("Error en hangup: {}", e))?;
    println!("   ✅ Llamada terminada");

    Ok(())
}

fn split_rtp_rtcp(
    transports: Vec<roomrtc::ice_stun::ice_transport::IceTransport>
) -> Result<(roomrtc::ice_stun::ice_transport::IceTransport, roomrtc::ice_stun::ice_transport::IceTransport), String> {
    use roomrtc::ice_stun::Component;
    
    let mut rtp_transport = None;
    let mut rtcp_transport = None;
    
    for transport in transports {
        match transport.component() {
            Component::RTP => rtp_transport = Some(transport),
            Component::RTCP => rtcp_transport = Some(transport),
        }
    }
    
    match (rtp_transport, rtcp_transport) {
        (Some(rtp), Some(rtcp)) => Ok((rtp, rtcp)),
        _ => Err("No se pudieron obtener ambos transports RTP y RTCP".into()),
    }
}

fn setup_secure_transports(
    transports: Vec<IceTransport>, 
    is_client: bool
) -> Result<(IceTransport, IceTransport), String> {
    
    let (mut rtp_transport, mut rtcp_transport) = split_rtp_rtcp(transports)?;
    
    rtp_transport.init_dtls_with_role(is_client)
        .map_err(|e| format!("DTLS RTP init failed: {}", e))?;
    rtcp_transport.init_dtls_with_role(is_client)
        .map_err(|e| format!("DTLS RTCP init failed: {}", e))?;
    
    rtp_transport.connect_dtls()
        .map_err(|e| format!("DTLS RTP handshake failed: {}", e))?;
    
    rtcp_transport.connect_dtls()
        .map_err(|e| format!("DTLS RTCP handshake failed: {}", e))?;

    Ok((rtp_transport, rtcp_transport))
}