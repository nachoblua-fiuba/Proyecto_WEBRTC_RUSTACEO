use crate::protocol::message::Message;
use std::collections::HashMap;

/// Construye el mensaje de REGISTER enviado por el Peer al servidor.
pub fn build_register_login_message(username: &str, password: &str, type_msg: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("username".to_string(), username.to_string());
    payload.insert("password".to_string(), password.to_string());

    Message::from_parts(type_msg, payload)
}

/// Mensaje enviado por el Peer para LOGOUT.
///
/// id: ID del usuario que quiere desloguearse.
pub fn build_logout_message(id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), id.to_string());

    Message::from_parts("logout", payload)
}

/// Mensaje enviado por el Peer para solicitar la lista de usuarios.
pub fn build_users_message(id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), id.to_string());
    Message::from_parts("users", payload)
}

/// Mensaje enviado por el Peer para iniciar una llamada a `target_id`.
pub fn build_call_message(id: u64, target_id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("target_id".to_string(), target_id.to_string());
    payload.insert("id".to_string(), id.to_string());
    Message::from_parts("call", payload)
}

/// Mensaje enviado por el Peer como respuesta a una llamada.
pub fn build_reply_message(target_id: u64, my_id: u64, sdp: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("target_id".to_string(), target_id.to_string());
    payload.insert("id".to_string(), my_id.to_string());
    payload.insert("sdp".to_string(), sdp.to_string()); // "" si rechazó
    Message::from_parts("reply", payload)
}

/// Mensaje enviado por el peer con el SDP answer.
pub fn build_answer_message(my_id: u64, target_id: u64, sdp: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), my_id.to_string());
    payload.insert("target_id".to_string(), target_id.to_string());
    payload.insert("sdp".to_string(), sdp.to_string()); // "" si no hay answer
    Message::from_parts("answer", payload)
}

/// Mensaje enviado por el peer para finalizar una llamada.
pub fn build_bye_message(my_id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), my_id.to_string());
    Message::from_parts("bye", payload)
}

pub fn build_timeout_message(my_id: u64, target_id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), my_id.to_string());
    payload.insert("target_id".to_string(), target_id.to_string());
    Message::from_parts("timeout", payload)
}
