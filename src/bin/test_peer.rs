// src/bin/test_peer_debug.rs
// Versión con debug para ver exactamente qué responde el servidor

use roomrtc::peer::peer::Peer;
use roomrtc::peer::errors::PeerError;
use roomrtc::peer::authenticator::AuthClient;

fn main() -> Result<(), PeerError> {
    println!("=== Test Peer DEBUG ===\n");

    // 1. Conectar al servidor
    println!("1. Conectando al servidor...");
    let mut auth_client = AuthClient::connect("127.0.0.1", 9000)?;
    println!("   ✅ Conectado\n");

    // 2. Registrar usuario (con debug)
    println!("2. Intentando registrar 'bob' (nuevo usuario)...");
    match auth_client.register("bob", "password123") {
        Ok(_) => println!("   ✅ Usuario registrado"),
        Err(e) => println!("   ℹ️  Error en registro: {}", e),
    }
    println!();

    // 3. Crear NUEVO AuthClient para login (conexión fresca)
    println!("3. Creando nueva conexión para login...");
    let mut auth_client = AuthClient::connect("127.0.0.1", 9000)?;
    println!("   ✅ Nueva conexión establecida\n");

    // 4. Login con debug manual
    println!("4. Intentando login como 'bob'...");
    
    use roomrtc::protocol::senders::build_register_login_message;
    let msg = build_register_login_message("bob", "password123", "login");
    
    println!("   → Enviando: {}", msg.encode());
    
    let response = auth_client.send_and_receive(&msg)?;
    
    println!("   ← Recibido tipo: {}", response.get_type());
    println!("   ← Recibido completo: {}", response.encode());
    
    // Mostrar todos los campos
    println!("   ← Campos:");
    for (key, value) in response.get_payload() {
        println!("      - {}: {}", key, value);
    }
    
    // Verificar qué esperamos vs qué recibimos
    if response.get_type() != "ack" {
        println!("\n   ❌ ERROR: Esperábamos tipo 'ack', recibimos '{}'", response.get_type());
        return Err(PeerError::SignalingError(
            format!("Tipo de mensaje incorrecto: {}", response.get_type())
        ));
    }
    
    let status = response.get("status")
        .ok_or_else(|| PeerError::SignalingError("No hay campo 'status'".into()))?;
    
    println!("\n   Status: {}", status);
    
    if status != "ok" {
        let aux = "unknown".to_string();
        let reason = response.get("reason").unwrap_or(&aux);
        println!("   ❌ Login falló: {}", reason);
        return Err(PeerError::SignalingError(format!("Login {}: {}", status, reason)));
    }
    
    let id_str = response.get("id")
        .ok_or_else(|| PeerError::SignalingError("No hay campo 'id'".into()))?;
    
    let id = id_str.parse::<u64>()
        .map_err(|_| PeerError::SignalingError("ID inválido".into()))?;
    
    println!("   ✅ Login exitoso. ID: {}\n", id);
    
    println!("=== Test DEBUG completado ===");
    Ok(())
}