use crate::protocol::message::Message;
use crate::protocol::responses::build_ack;
use crate::signaling_server::server_state::ServerState;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock, mpsc};
use std::thread;
use crate::signaling_server::tls_stream::TlsStream;
use crate::logger::SimpleLogger;

pub fn receive_message(
    stream: &mut TlsStream,
    resp_tx: &Sender<Message>,
    line_buffer: &mut String,
    logger: &SimpleLogger,
) -> Option<Message> {
    let chunk = match stream.try_read_message() {
        Ok(Some(s)) => s,
        Ok(None) => {
            return None;
        }
        Err(e) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                logger.info("Cliente cerró conexión (EOF)");
                return None;
            }
            logger.error(&format!("Error leyendo TLS: {}", e));
            let _ = resp_tx.send(build_ack("error", &format!("Failed to read: {e}")));
            return None;
        }
    };
    line_buffer.push_str(&chunk);
    if let Some(pos) = line_buffer.find('\n') {
        let line = line_buffer[..=pos].to_string();
        line_buffer.drain(..=pos);
        logger.debug(&format!("Línea completa recibida: {:?}", line.trim()));
        match Message::new(line.trim()) {
            Ok(msg) => return Some(msg),
            Err(_) => {
                logger.warn("Mensaje mal formado");
                let _ = resp_tx.send(build_ack("error", "Malformed message"));
                return None;
            }
        }
    }
    None
}

pub fn receive_message_login(
    stream: &mut TlsStream,
    logger: &SimpleLogger,
) -> Option<Message> {
    let mut line = String::new();
    match stream.read_line(&mut line) {
        Ok(0) => {
            logger.debug("Cliente cerró conexión durante login (EOF)");
            return None;
        }
        Ok(_) => {}
        Err(e) => {
            logger.error(&format!("Error leyendo línea: {}", e));
            let _ = send_response_to_client(stream, &build_ack("error", "Failed to read from socket"), logger);
            return None;
        }
    }
    match Message::new(&line) {
        Ok(msg) => Some(msg),
        Err(_) => {
            logger.warn("Mensaje de login mal formado");
            let _ = send_response_to_client(stream, &build_ack("error", "Malformed message"), logger);
            None
        }
    }
}
/// Valida si el mensaje es de tipo login o register
pub fn validate_message_type(
    tls_stream: &mut TlsStream,
    msg: &Message,
    logger: &SimpleLogger,
) -> bool {
    let msg_type = msg.get_type();
    if msg_type != "login" && msg_type != "register" {
        logger.warn(&format!("Tipo de mensaje inválido: {}", msg_type));
        let _ = send_response_to_client(
            tls_stream,
            &build_ack("error", "Expected login or register message"),
            logger,
        );
        false
    } else {
        logger.debug(&format!("Tipo de mensaje válido: {}", msg_type));
        true
    }
}

/// Recibe la respuesta del hilo principal
pub fn receive_response(resp_rx: &mpsc::Receiver<Message>) -> Option<Message> {
    resp_rx.recv().ok()
}

/// Envía la respuesta al cliente
pub fn send_response_to_client(
    tls_stream: &mut TlsStream,
    msg: &Message,
    logger: &SimpleLogger,
) -> std::io::Result<()> {
    let encoded = msg.encode();
    logger.debug(&format!("Enviando mensaje: {}", encoded));
    tls_stream.write_all((encoded + "\n").as_bytes())?;
    logger.debug("Datos enviados y flusheados exitosamente");
    Ok(())
}

/// Decide si se debe salir del loop
pub fn should_exit_loop(msg: &Message, response: &Message) -> bool {
    match response.get("status") {
        Some(s) if s == "ok" && msg.get_type() == "login" => true,
        _ => false,
    }
}

pub fn extract_user_id(response: &Message) -> Option<u64> {
    response.get("id").and_then(|v| v.parse::<u64>().ok())
}

pub fn cleanup_client(client_tx: Arc<Sender<Message>>, writer_thread: thread::JoinHandle<()>) {
    drop(client_tx);
    writer_thread.join().ok();
}

pub fn cleanup_user_on_disconnect(
    client_id: u64, 
    state: &Arc<RwLock<ServerState>>,
    logger: &SimpleLogger,  // ← NUEVO PARÁMETRO
) {
    logger.info(&format!("Limpiando recursos del usuario {}", client_id));
    
    if let Ok(mut st) = state.write() {
        st.mark_user_disconnected(client_id);
        st.remove_connection(client_id);
        logger.debug(&format!("Recursos del usuario {} limpiados", client_id));
    } else {
        logger.error(&format!("Error obteniendo lock para limpiar usuario {}", client_id));
    }
}

/*
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn make_message(raw: &str) -> Message {
        Message::new(raw).unwrap()
    }

    #[test]
    fn test_should_exit_loop() {
        let msg_login = make_message("login|user=alice;password=123");
        let resp_ok = make_message("login|status=ok");
        let resp_fail = make_message("login|status=error");

        assert!(should_exit_loop(&msg_login, &resp_ok));
        assert!(!should_exit_loop(&msg_login, &resp_fail));

        let msg_register = make_message("register|user=bob;password=456");
        assert!(!should_exit_loop(&msg_register, &resp_ok));
    }

    #[test]
    fn test_receive_response() {
        let (tx, rx) = mpsc::channel();
        let msg = make_message("login|status=ok");
        tx.send(msg.clone()).unwrap();

        let received = receive_response(&rx).unwrap();
        assert_eq!(received.get_type(), "login");
        assert_eq!(received.get("status").unwrap(), "ok");
    }
}
*/