use crate::protocol::message::Message;
use crate::protocol::responses::build_ack;
use crate::signaling_server::server_state::ServerState;
use std::io::{Write};
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock, mpsc};
use std::thread;
use crate::signaling_server::tls_stream::TlsStream;
use std::sync::Mutex;
use std::io::Read;

fn read_line_bytes(
    stream: &Arc<Mutex<TlsStream>>,
    resp_tx: &Arc<Sender<Message>>,
) -> Result<Vec<u8>, ()> {
    let mut bytes = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        println!("Hasta aca llegue 16");
        let n = {
            let mut guard = stream.lock().map_err(|_| ())?;
            println!("Hasta aca llegue 17");
            match guard.read(&mut buf) {
                Ok(n) => n,
                Err(_) => {
                    let _ = resp_tx.send(build_ack("error", "Failed to read TLS stream"));
                    println!("Hasta aca llegue 18");
                    return Err(());
                }
            }
        };
        if n == 0 {
            println!("Hasta aca llegue 19");
            return Err(()); 
        }
        println!("Hasta aca llegue 20");
        if let Some(pos) = buf[..n].iter().position(|&b| b == b'\n') {
            bytes.extend_from_slice(&buf[..pos]);
            break;
        } else {
            bytes.extend_from_slice(&buf[..n]);
        }
    }
    Ok(bytes)
}

pub fn receive_message(
    stream: &Arc<Mutex<TlsStream>>,
    resp_tx: &Arc<Sender<Message>>,
) -> Option<Message> {
    println!("Hasta aca llegue 13");
    let bytes = read_line_bytes(stream, resp_tx).ok()?;
    println!("Hasta aca llegue 14");
    let line = match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(_) => {
            let _ = resp_tx.send(build_ack("error", "Received non-UTF8 data"));
            return None;
        }
    };
    println!("Hasta aca llegue 15");
    match Message::new(&line) {
        Ok(msg) => Some(msg),
        Err(_) => {
            let _ = resp_tx.send(build_ack("error", "Malformed message"));
            None
        }
    }
}



/// Valida si el mensaje es de tipo login o register
pub fn validate_message_type(resp_tx: &Arc<Sender<Message>>, msg: &Message) -> bool {
    let msg_type = msg.get_type();

    if msg_type != "login" && msg_type != "register" {
        let _ = resp_tx.send(build_ack("error", "Expected login or register message"));
        false
    } else {
        true
    }
}

/// Recibe la respuesta del hilo principal
pub fn receive_response(resp_rx: &mpsc::Receiver<Message>) -> Option<Message> {
    resp_rx.recv().ok()
}

/// Envía la respuesta al cliente
pub fn send_response_to_client(
    tls_stream: &Arc<Mutex<TlsStream>>,
    msg: &Message,
) -> std::io::Result<()> {
    println!("Hasta aca llegue 300");
    let encoded = msg.encode() + "\n";
    println!("Hasta aca llegue 301");
    let mut stream = tls_stream
        .lock()
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "TLS lock poisoned"))?;
    println!("Hasta aca llegue 302");
    stream.write_all(encoded.as_bytes())?;
    println!("Hasta aca llegue 303");
    stream.flush()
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
    println!("Hasta aca llegue 100");
    writer_thread.join().ok();
}

pub fn cleanup_user_on_disconnect(client_id: u64, state: &Arc<RwLock<ServerState>>) {
    if let Ok(mut st) = state.write() {
        st.mark_user_disconnected(client_id);
        st.remove_connection(client_id);
    }
}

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
