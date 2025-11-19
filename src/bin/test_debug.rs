// src/bin/test_signaling_flow_debug.rs
// Debug del flujo completo de signaling para videollamada

use roomrtc::peer::authenticator::AuthClient;
use roomrtc::protocol::senders::{build_call_message, build_reply_message, build_answer_message};
use std::thread;
use std::time::Duration;

fn main() {
    println!("=== Debug Flujo de Signaling ===\n");
    println!("Ejecuta este test en DOS terminales:\n");
    println!("Terminal 1: cargo run --bin test_signaling_flow_debug -- callee");
    println!("Terminal 2: cargo run --bin test_signaling_flow_debug -- caller\n");

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("Uso: {} [caller|callee]", args[0]);
        std::process::exit(1);
    }

    match args[1].as_str() {
        "caller" => run_caller(),
        "callee" => run_callee(),
        _ => eprintln!("Modo debe ser 'caller' o 'callee'"),
    }
}

fn run_caller() {
    println!("=== CALLER (Alice) ===\n");
    
    match caller_flow() {
        Ok(_) => println!("\n✅ Flujo completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn caller_flow() -> Result<(), String> {
    // 1. Login
    println!("1. Login como Alice...");
    let mut alice = AuthClient::connect("192.168.1.38", 9000)
        .map_err(|e| format!("Error conectando: {:?}", e))?;
    let _ = alice.register("alice", "pass");
    let alice_id = alice.login("alice", "pass")
        .map_err(|e| format!("Error en login: {:?}", e))?;
    println!("   ✅ ID: {}\n", alice_id);

    // 2. Esperar a Bob
    println!("2. Esperando a Bob... (5 segundos)");
    thread::sleep(Duration::from_secs(5));
    
    // Obtener lista de usuarios para encontrar el ID de Bob
    println!("3. Obteniendo lista de usuarios...");
    let users_msg = roomrtc::protocol::senders::build_users_message(alice_id);
    let users_response = alice.send_and_receive(&users_msg)
        .map_err(|e| format!("Error obteniendo usuarios: {:?}", e))?;
    
    // Parsear la respuesta para encontrar a Bob
    let users_payload = users_response.get_payload();
    println!("   ← Usuarios: {:?}", users_payload);
    
    // Buscar el ID de Bob en la lista
    let bob_id = users_payload
        .iter() 
        .find(|(_, user_info)| user_info.starts_with("bob:")) 
        .and_then(|(id_str, _)| id_str.parse::<u64>().ok())
        .ok_or_else(|| "Bob no está conectado".to_string())?;
        
    println!("   ✅ Bob encontrado con ID: {}\n", bob_id);
    
    // 4. Enviar CALL
    println!("4. Enviando CALL a Bob (ID: {})...", bob_id);
    let call_msg = build_call_message(alice_id, bob_id);
    println!("   → Enviado: {}", call_msg.encode());
    
    // Primero enviamos el mensaje
    alice.send_message(&call_msg)
        .map_err(|e| format!("Error enviando call: {:?}", e))?;
    
    // Luego recibimos el ACK del servidor
    let call_ack = alice.receive_event()
        .map_err(|e| format!("Error recibiendo ACK: {:?}", e))?;
    println!("   ← ACK del servidor: {}", call_ack.encode());
    
    if call_ack.get_type() != "ack" {
        println!("   ⚠️  Advertencia: Esperaba ACK, recibí: {}", call_ack.get_type());
    }

    // 5. Esperar REPLY de Bob
    println!("5. Esperando REPLY de Bob...");
    let reply_event = alice.receive_event()
        .map_err(|e| format!("Error recibiendo evento: {:?}", e))?;
    
    println!("   ← Tipo recibido: {}", reply_event.get_type());
    println!("   ← Mensaje completo: {}", reply_event.encode());
    
    if reply_event.get_type() != "event" {
        println!("   ❌ ERROR: No es un evento!");
        return Err(format!("Esperaba 'event', recibí '{}'", reply_event.get_type()).into());
    }
    
    let command = reply_event.get("command")
        .ok_or_else(|| "No hay campo 'command'".to_string())?;
    println!("   ← Comando: {}", command);
    
    if command != "reply" {
        println!("   ❌ ERROR: No es 'reply'!");
        return Err(format!("Esperaba 'reply', recibí '{}'", command).into());
    }
    
    let sdp = reply_event.get("sdp")
        .ok_or_else(|| "No hay campo 'sdp'".to_string())?;
    
    // Desescapar saltos de línea
    let sdp_unescaped = sdp.replace("\\n", "\n");
    
    println!("   ← SDP recibido: {} caracteres", sdp_unescaped.len());
    println!("   ← Primeras 100 chars: {}...\n", &sdp_unescaped.chars().take(100).collect::<String>());

    // 6. Enviar ANSWER a Bob
    println!("6. Enviando ANSWER a Bob...");
    let fake_answer_sdp = "v=0\no=- 123 0 IN IP4 192.168.1.38\ns=-\nt=0 0\n";
    
    // Escapar saltos de línea (el protocolo usa \n como delimitador de mensajes)
    let escaped_sdp = fake_answer_sdp.replace('\n', "\\n");
    
    let answer_msg = build_answer_message(alice_id, bob_id, &escaped_sdp);
    println!("   → Enviado: {}", answer_msg.encode());
    
    alice.send_message(&answer_msg)
        .map_err(|e| format!("Error enviando answer: {:?}", e))?;
    
    // Recibir ACK del servidor
    let answer_ack = alice.receive_event()
        .map_err(|e| format!("Error recibiendo ACK de answer: {:?}", e))?;
    println!("   ← ACK del servidor: {}", answer_ack.encode());
    println!("   ✅ Answer enviado\n");

    println!("✅ Flujo de signaling completado exitosamente!");
    
    Ok(())
}

fn run_callee() {
    println!("=== CALLEE (Bob) ===\n");
    
    match callee_flow() {
        Ok(_) => println!("\n✅ Flujo completado"),
        Err(e) => eprintln!("\n❌ Error: {}", e),
    }
}

fn callee_flow() -> Result<(), String> {
    // 1. Login
    println!("1. Login como Bob...");
    let mut bob = AuthClient::connect("192.168.1.38", 9000)
        .map_err(|e| format!("Error conectando: {:?}", e))?;
    let _ = bob.register("bob", "pass");
    let bob_id = bob.login("bob", "pass")
        .map_err(|e| format!("Error en login: {:?}", e))?;
    println!("   ✅ ID: {}\n", bob_id);

    // 2. Esperar CALL de Alice
    println!("2. Esperando CALL de Alice...");
    let call_event = bob.receive_event()
        .map_err(|e| format!("Error recibiendo evento: {:?}", e))?;
    
    println!("   ← Tipo recibido: {}", call_event.get_type());
    println!("   ← Mensaje completo: {}", call_event.encode());
    
    if call_event.get_type() != "event" {
        return Err(format!("Esperaba 'event', recibí '{}'", call_event.get_type()).into());
    }
    
    let command = call_event.get("command")
        .ok_or_else(|| "No hay campo 'command'".to_string())?;
    println!("   ← Comando: {}", command);
    
    if command != "call" {
        return Err(format!("Esperaba 'call', recibí '{}'", command).into());
    }
    
    let caller_id_str = call_event.get("id")
        .ok_or_else(|| "No hay campo 'id'".to_string())?;
    let caller_id: u64 = caller_id_str.parse()
        .map_err(|e| format!("Error parseando ID: {}", e))?;
    println!("   ← Caller ID: {}\n", caller_id);

    // 3. Enviar REPLY a Alice
    println!("3. Enviando REPLY a Alice...");
    let fake_offer_sdp = "v=0\no=- 456 0 IN IP4 192.168.1.38\ns=-\nt=0 0\n";
    
    // Escapar saltos de línea (el protocolo usa \n como delimitador de mensajes)
    let escaped_sdp = fake_offer_sdp.replace('\n', "\\n");
    
    let reply_msg = build_reply_message(caller_id, bob_id, &escaped_sdp);
    println!("   → Enviado: {}", reply_msg.encode());
    
    bob.send_message(&reply_msg)
        .map_err(|e| format!("Error enviando reply: {:?}", e))?;
    
    // Recibir ACK del servidor
    let reply_ack = bob.receive_event()
        .map_err(|e| format!("Error recibiendo ACK de reply: {:?}", e))?;
    println!("   ← ACK del servidor: {}", reply_ack.encode());
    println!("   ✅ Reply enviado\n");

    // 4. Esperar ANSWER de Alice
    println!("4. Esperando ANSWER de Alice...");
    let answer_event = bob.receive_event()
        .map_err(|e| format!("Error recibiendo evento: {:?}", e))?;
    
    println!("   ← Tipo recibido: {}", answer_event.get_type());
    println!("   ← Mensaje completo: {}", answer_event.encode());
    
    if answer_event.get_type() != "event" {
        println!("   ❌ ERROR: No es un evento!");
        println!("   ℹ️  Probablemente el servidor respondió con 'ack' en vez de reenviar el evento");
        return Err(format!("Esperaba 'event', recibí '{}'", answer_event.get_type()));
    }
    
    let command = answer_event.get("command")
        .ok_or_else(|| "No hay campo 'command'".to_string())?;
    println!("   ← Comando: {}", command);
    
    if command != "answer" {
        return Err(format!("Esperaba 'answer', recibí '{}'", command));
    }
    
    let sdp = answer_event.get("sdp")
        .ok_or_else(|| "No hay campo 'sdp'".to_string())?;
    
    // Desescapar saltos de línea
    let sdp_unescaped = sdp.replace("\\n", "\n");
    
    println!("   ← SDP recibido: {} caracteres\n", sdp_unescaped.len());

    println!("✅ Flujo de signaling completado exitosamente!");
    
    Ok(())
}