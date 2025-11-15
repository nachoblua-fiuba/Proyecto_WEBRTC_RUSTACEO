use std::io::{BufRead, Write};
use std::sync::{mpsc, Arc, RwLock};
use crate::protocol::message::Message;
use std::sync::mpsc::Sender;
use crate::protocol::responses::build_ack;
use std::thread;
use crate::signaling_server::server_state::ServerState;

pub fn receive_message<R: BufRead>(
    reader: &mut R,
    resp_tx: &Arc<Sender<Message>>,
) -> Option<Message> {
    let mut line = String::new();
    match reader.read_line(&mut line) {
        Ok(0) => return None,
        Ok(_) => {}
        Err(_) => {
            let _ = resp_tx.send(build_ack("error","Failed to read from socket"));
            return None;
        }
    }
    match Message::new(&line) {
        Ok(msg) => Some(msg),
        Err(_) => {
            let _ = resp_tx.send(build_ack("error","Malformed message"));
            None
        }
    }
}

/// Valida si el mensaje es de tipo login o register
pub fn validate_message_type(resp_tx: &Arc<Sender<Message>>, msg: &Message) -> bool {
    let msg_type = msg.get_type();

    if msg_type != "login" && msg_type != "register" {
        let _ = resp_tx.send(build_ack("error","Expected login or register message"));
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
pub fn send_response_to_client<W: Write>(writer: &mut W, msg: &Message) -> std::io::Result<()> {
    let encoded = msg.encode() + "\n";
    writer.write_all(encoded.as_bytes())?;
    writer.flush()
}

/// Decide si se debe salir del loop
pub fn should_exit_loop(msg: &Message, response: &Message) -> bool {
    match response.get("status") {
        Some(s) if s == "ok" && msg.get_type() == "login" => true,
        _ => false,
    }
}

pub fn extract_user_id(response: &Message) -> Option<u64> {
    response
        .get("id")
        .and_then(|v| v.parse::<u64>().ok())
}

pub fn cleanup_client(client_tx: Arc<Sender<Message>>, writer_thread: thread::JoinHandle<()>) {
    drop(client_tx);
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
    use std::io::{BufWriter};
    use std::sync::mpsc;

    fn make_message(raw: &str) -> Message {
        Message::new(raw).unwrap()
    }

    #[test]
    fn test_send_response_to_client() {
        let msg = make_message("login|status=ok");
        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(&mut buffer);
            send_response_to_client(&mut writer, &msg).unwrap();
        }
        let output = String::from_utf8(buffer).unwrap();
        assert!(output.contains("login|status=ok"));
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
