// src/bin/test_full_videocall.rs
// Test completo de videollamada con transmisión de video real

use roomrtc::peer::peer::Peer;
use roomrtc::peer::errors::PeerError;
use roomrtc::media_capture_n_encoding::videopipeline::MediaPipeline;
use roomrtc::media_capture_n_encoding::framergb8::FrameRgb8;
use roomrtc::media_capture_n_encoding::mediaerror::MediaError;

use std::thread;
use std::time::Duration;
use std::sync::mpsc::sync_channel;
use std::sync::Arc;

fn main() {
    println!("=== Test Videollamada Completa ===\n");
    println!("Este test simula una videollamada real con video");
    println!("Necesitas ejecutar en DOS terminales:\n");
    println!("  Terminal 1: cargo run --bin test_full_videocall -- callee");
    println!("  Terminal 2: cargo run --bin test_full_videocall -- caller\n");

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
    println!("=== CALLER (Alice) ===\n");
    
    match caller_flow() {
        Ok(_) => println!("\n✅ Caller completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn caller_flow() -> Result<(), String> {
    // 1. Conectar y autenticar
    println!("1. Conectando como Alice...");
    let mut alice = Peer::connect("192.168.1.43", 9000, "alice")
        .map_err(|e| format!("Error conectando: {}", e))?;
    let _ = alice.register("alice", "pass123");
    let alice_id = alice.login("alice", "pass123")
        .map_err(|e| format!("Error en login: {}", e))?;
    println!("   ✅ Alice conectada (ID: {})\n", alice_id);

    // 2. Esperar a que Bob se conecte
    println!("2. Esperando a que Bob se conecte...");
    let bob_id = loop {
        thread::sleep(Duration::from_secs(2));
        let users = alice.get_users()
            .map_err(|e| format!("Error obteniendo usuarios: {}", e))?;
        
        if let Some((id, _)) = users.iter().find(|(_, (name, _))| name == "bob") {
            println!("   ✅ Bob detectado (ID: {})\n", id);
            break *id;
        }
        println!("   ⏳ Esperando...");
    };

    // 3. Iniciar llamada e ICE
    println!("3. Iniciando llamada a Bob...");
    let mut agent = alice.start_videocall(bob_id)
        .map_err(|e| format!("Error iniciando llamada: {}", e))?;
    println!("   ✅ Call enviado");
    
    println!("4. Esperando reply de Bob y conectando ICE...");
    let transports = alice.receive_answer_and_connect(&mut agent)
        .map_err(|e| format!("Error conectando ICE: {}", e))?;
    println!("   ✅ ICE conectado. Transports: {}\n", transports.len());

    // 4. Separar RTP y RTCP
    println!("5. Configurando transports RTP/RTCP...");
    let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;
    
    // CORRECCIÓN: usar socket().local_addr() en vez de local_addr() directo
    let rtp_local = rtp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTP: {}", e))?;
    let rtcp_local = rtcp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTCP: {}", e))?;
    
    println!("   ✅ RTP local:  {}", rtp_local);
    println!("   ✅ RTP remoto: {}", rtp_transport.remote_addr());
    println!("   ✅ RTCP local: {}", rtcp_local);
    println!("   ✅ RTCP remoto: {}\n", rtcp_transport.remote_addr());

    // 5. Obtener SSRCs
    let ssrcs_sender = alice.get_ssrc_sender();
    let ssrcs_receiver = alice.get_ssrc_receiver();
    
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        return Err("No hay SSRCs disponibles".into());
    }
    
    // CORRECCIÓN: usar id() en vez de get_ssrc()
    let ssrc_sender = ssrcs_sender[0].id();
    let ssrc_receiver = ssrcs_receiver[0].id();
    
    println!("6. SSRCs configurados:");
    println!("   → Local (envío): {}", ssrc_sender);
    println!("   → Remoto (recibo): {}\n", ssrc_receiver);

    // 6. Crear pipeline de video
    println!("7. Iniciando pipeline de video...");
    let pipeline = Arc::new(MediaPipeline::new(ssrc_sender, ssrc_receiver));
    
    // Canal para recibir frames del video remoto (opcional, para debug)
    let (frame_tx, frame_rx) = sync_channel::<FrameRgb8>(5);
    
        // Clonar para los threads
    let pipeline_sender = Arc::clone(&pipeline);
    let rtp_sender = rtp_transport.clone();
    let rtcp_sender = rtcp_transport.clone();

    std::thread::spawn(move || {
        println!("[THREAD-SENDER] Iniciando envío RTP...");
        if let Err(e) = pipeline_sender.start_sender(rtp_sender, rtcp_sender, None) {
            eprintln!("[ERROR-SENDER] {:?}", e);
        }
    });

    let pipeline_receiver = Arc::clone(&pipeline);
    let rtp_receiver = rtp_transport.clone();
    let rtcp_receiver = rtcp_transport.clone();

    std::thread::spawn(move || {
        println!("[THREAD-RECEIVER] Iniciando recepción RTP...");
        if let Err(e) = pipeline_receiver.start_receiver(rtp_receiver, rtcp_receiver, frame_tx) {
            eprintln!("[ERROR-RECEIVER] {:?}", e);
        }
    });

    println!("     🚀 Sender & Receiver activos\n");

    // 7. Mantener la llamada activa y monitorear
    println!("8. Videollamada en progreso...");
    println!("   Presiona Ctrl+C para terminar\n");
    
    let mut frame_count = 0;
    let start = std::time::Instant::now();
    
    loop {
        // Verificar si recibimos frames
        match frame_rx.try_recv() {
            Ok(_frame) => {
                frame_count += 1;
                if frame_count % 30 == 0 {  // Cada 30 frames (aprox 1 seg)
                    let elapsed = start.elapsed().as_secs();
                    let fps = if elapsed > 0 { 
                        frame_count as f64 / elapsed as f64 
                    } else { 
                        0.0 
                    };
                    println!("   📹 Frames recibidos: {} (FPS: {:.1})", frame_count, fps);
                }
            }
            Err(_) => {
                // No hay frame disponible, continuar
            }
        }
        
        thread::sleep(Duration::from_millis(33));  // ~30 FPS
        
        // Terminar después de 20 segundos para el test
        if start.elapsed().as_secs() > 20 {
            println!("\n   ⏱️  Test de 20 segundos completado");
            break;
        }
    }

    // 8. Shutdown
    println!("\n9. Finalizando llamada...");
    pipeline.shutdown();
    thread::sleep(Duration::from_millis(500));  // Dar tiempo al shutdown
    alice.hangup()
        .map_err(|e| format!("Error en hangup: {}", e))?;
    println!("   ✅ Llamada terminada");

    Ok(())
}

fn run_callee() {
    println!("=== CALLEE (Bob) ===\n");
    
    match callee_flow() {
        Ok(_) => println!("\n✅ Callee completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn callee_flow() -> Result<(), String> {
    // 1. Conectar y autenticar
    println!("1. Conectando como Bob...");
    let mut bob = Peer::connect("192.168.1.43", 9000, "bob")
        .map_err(|e| format!("Error conectando: {}", e))?;
    let _ = bob.register("bob", "pass456");
    let bob_id = bob.login("bob", "pass456")
        .map_err(|e| format!("Error en login: {}", e))?;
    println!("   ✅ Bob conectado (ID: {})\n", bob_id);

    // 2. Esperar llamada
    println!("2. Esperando llamada entrante...");
    let (caller_id, caller_name) = bob.wait_for_incoming_call()
        .map_err(|e| format!("Error esperando llamada: {}", e))?;
    println!("   ✅ Llamada de {} (ID: {})\n", caller_name, caller_id);

    // 3. Aceptar llamada
    println!("3. Aceptando llamada y conectando ICE...");
    let transports = bob.join_videocall(caller_id)
        .map_err(|e| format!("Error aceptando llamada: {}", e))?;
    println!("   ✅ ICE conectado. Transports: {}\n", transports.len());

    // 4. Separar RTP y RTCP
    println!("4. Configurando transports RTP/RTCP...");
    let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;
    
    let rtp_local = rtp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTP: {}", e))?;
    let rtcp_local = rtcp_transport.socket().local_addr()
        .map_err(|e| format!("Error obteniendo dirección RTCP: {}", e))?;
    
    println!("   ✅ RTP local:  {}", rtp_local);
    println!("   ✅ RTP remoto: {}", rtp_transport.remote_addr());
    println!("   ✅ RTCP local: {}", rtcp_local);
    println!("   ✅ RTCP remoto: {}\n", rtcp_transport.remote_addr());

    // 5. Obtener SSRCs
    let ssrcs_sender = bob.get_ssrc_sender();
    let ssrcs_receiver = bob.get_ssrc_receiver();
    
    if ssrcs_sender.is_empty() || ssrcs_receiver.is_empty() {
        return Err("No hay SSRCs disponibles".into());
    }
    
    let ssrc_sender = ssrcs_sender[0].id();
    let ssrc_receiver = ssrcs_receiver[0].id();
    
    println!("5. SSRCs configurados:");
    println!("   → Local (envío): {}", ssrc_sender);
    println!("   → Remoto (recibo): {}\n", ssrc_receiver);

    // 6. Crear pipeline de video
    println!("6. Iniciando pipeline de video...");
    let pipeline = Arc::new(MediaPipeline::new(ssrc_sender, ssrc_receiver));
    
    // Canal para recibir frames del video remoto
    let (frame_tx, frame_rx) = sync_channel::<FrameRgb8>(5);
    
        // Clonar para los threads
    let pipeline_sender = Arc::clone(&pipeline);
    let rtp_sender = rtp_transport.clone();
    let rtcp_sender = rtcp_transport.clone();

    std::thread::spawn(move || {
        println!("[THREAD-SENDER] Iniciando envío RTP...");
        if let Err(e) = pipeline_sender.start_sender(rtp_sender, rtcp_sender, None) {
            eprintln!("[ERROR-SENDER] {:?}", e);
        }
    });

    let pipeline_receiver = Arc::clone(&pipeline);
    let rtp_receiver = rtp_transport.clone();
    let rtcp_receiver = rtcp_transport.clone();

    std::thread::spawn(move || {
        println!("[THREAD-RECEIVER] Iniciando recepción RTP...");
        if let Err(e) = pipeline_receiver.start_receiver(rtp_receiver, rtcp_receiver, frame_tx) {
            eprintln!("[ERROR-RECEIVER] {:?}", e);
        }
    });

println!("   🚀 Sender & Receiver activos\n");

    // 7. Mantener la llamada activa
    println!("7. Videollamada en progreso...");
    println!("   Presiona Ctrl+C para terminar\n");
    
    let mut frame_count = 0;
    let start = std::time::Instant::now();
    
    loop {
        match frame_rx.try_recv() {
            Ok(_frame) => {
                frame_count += 1;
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
        
        thread::sleep(Duration::from_millis(33));
        
        if start.elapsed().as_secs() > 20 {
            println!("\n   ⏱️  Test de 20 segundos completado");
            break;
        }
    }

    // 8. Shutdown
    println!("\n8. Finalizando llamada...");
    pipeline.shutdown();
    thread::sleep(Duration::from_millis(500));
    bob.hangup()
        .map_err(|e| format!("Error en hangup: {}", e))?;
    println!("   ✅ Llamada terminada");

    Ok(())
}

// Función auxiliar para separar transports RTP/RTCP
fn split_rtp_rtcp(
    transports: Vec<roomrtc::ice::ice_transport::IceTransport>
) -> Result<(roomrtc::ice::ice_transport::IceTransport, roomrtc::ice::ice_transport::IceTransport), String> {
    use roomrtc::ice::Component;
    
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