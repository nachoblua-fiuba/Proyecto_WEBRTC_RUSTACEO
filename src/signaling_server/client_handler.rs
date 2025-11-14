use std::io::{BufRead, Write};
use std::sync::{mpsc, Arc};
use crate::protocol::message::Message;
use std::sync::mpsc::Sender;
use crate::protocol::responses::build_error_message;

pub fn receive_message<R: BufRead>(
    reader: &mut R,
    resp_tx: &Arc<Sender<Message>>,
) -> Option<Message> {
    let mut line = String::new();
    match reader.read_line(&mut line) {
        Ok(0) => return None,
        Ok(_) => {}
        Err(_) => {
            let _ = resp_tx.send(build_error_message("Failed to read from socket"));
            return None;
        }
    }
    match Message::new(&line) {
        Ok(msg) => Some(msg),
        Err(_) => {
            let _ = resp_tx.send(build_error_message("Malformed message"));
            None
        }
    }
}

/// Valida si el mensaje es de tipo login o register
pub fn validate_message_type(resp_tx: &Arc<Sender<Message>>, msg: &Message) -> bool {
    let msg_type = msg.get_type();

    if msg_type != "login" && msg_type != "register" {
        let _ = resp_tx.send(build_error_message("Expected login or register message"));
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

/// Envía un mensaje de error al cliente
pub fn send_error<W: Write>(writer: &mut W, reason: &str) {
    let mut payload = std::collections::HashMap::new();
    payload.insert("reason".to_string(), reason.to_string());
    let msg = Message::from_parts("error", payload);
    let _ = send_response_to_client(writer, &msg);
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
    fn test_send_error() {
        let mut buffer = Vec::new();
        {
            let mut writer = BufWriter::new(&mut buffer);
            send_error(&mut writer, "Something went wrong");
        }
        let output = String::from_utf8(buffer).unwrap();
        assert!(output.contains("error|reason=Something went wrong"));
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
