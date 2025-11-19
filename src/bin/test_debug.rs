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
    
    let bob_id = 2; // Asumimos que Bob tiene ID 2
    
    // 3. Enviar CALL
    println!("3. Enviando CALL a Bob (ID: {})...", bob_id);
    let call_msg = build_call_message(alice_id, bob_id);
    println!("   → Enviado: {}", call_msg.encode());
    
    let call_response = alice.send_and_receive(&call_msg)
        .map_err(|e| format!("Error en send_and_receive: {:?}", e))?;
    println!("   ← Respuesta tipo: {}", call_response.get_type());
    println!("   ← Respuesta: {}\n", call_response.encode());

    // 4. Esperar REPLY de Bob
    println!("4. Esperando REPLY de Bob...");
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
    println!("   ← SDP recibido: {} caracteres", sdp.len());
    println!("   ← Primeras 100 chars: {}...\n", &sdp.chars().take(100).collect::<String>());

    // 5. Enviar ANSWER a Bob
    println!("5. Enviando ANSWER a Bob...");
    let fake_answer_sdp = "v=0\no=- 123 0 IN IP4 192.168.1.38\ns=-\nt=0 0\n";
    let answer_msg = build_answer_message(alice_id, bob_id, fake_answer_sdp);
    println!("   → Enviado: {}", answer_msg.encode());
    
    alice.send_message(&answer_msg)
        .map_err(|e| format!("Error enviando answer: {:?}", e))?;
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
    let reply_msg = build_reply_message(caller_id, bob_id, fake_offer_sdp);
    println!("   → Enviado: {}", reply_msg.encode());
    
    bob.send_message(&reply_msg)
        .map_err(|e| format!("Error enviando reply: {:?}", e))?;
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
    println!("   ← SDP recibido: {} caracteres\n", sdp.len());

    println!("✅ Flujo de signaling completado exitosamente!");
    
    Ok(())
}