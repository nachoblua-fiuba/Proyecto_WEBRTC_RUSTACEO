use std::collections::HashMap;
use crate::protocol::message::Message;

pub fn build_base_ack(command: &str, status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("command".to_string(), command.to_string());
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("ack", payload)
}

pub fn build_ack(status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("ack", payload)
}

pub fn build_register_response() -> Message {
    build_base_ack("register", "ok", "")
}

/// Respuesta del servidor a un LOGIN.
///
/// status: "ok" o "error"
/// id: id numérico del usuario si status="ok", sino ""
/// reason: "" si ok, o motivo del error
pub fn build_login_response(id: u64) -> Message {
    let mut msg = build_base_ack("login", "ok", "");
    msg.insert("id".to_string(), id.to_string());
    msg
}

/// Respuesta del servidor a un LOGOUT.
///
/// status: "ok" o "error"
/// reason: vacío si ok, o descripción del error.
pub fn build_logout_response() -> Message {
    build_base_ack("logout", "ok", "")
}

/// Respuesta del servidor al mensaje bye enviado por un peer.
pub fn build_bye_response(status: &str, reason: &str) -> Message {
    build_base_ack("bye", status, reason)
}

/// Mensaje base para notificaciones a terceros (tipo Event)
fn build_base_event(command: &str, mut payload: HashMap<String, String>) -> Message {
    payload.insert("command".to_string(), command.to_string());
    Message::from_parts("event", payload)
}

/// Notificación enviada al target de la llamada.
pub fn build_incoming_call(from_id: u64, from_username: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), from_id.to_string());
    payload.insert("username".to_string(), from_username.to_string());
    build_base_event("call", payload)
}

/// Mensaje enviado al target (el que inició la llamada).
/// Contiene la sdp (o vacío si rechazó) y el username del que responde.
pub fn build_incoming_reply(sdp: &str, username: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("sdp".to_string(), sdp.to_string());
    payload.insert("username".to_string(), username.to_string());
    build_base_event("reply", payload)
}

/// Mensaje hacia el target con el SDP answer.
pub fn build_incoming_answer(sdp: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("sdp".to_string(), sdp.to_string());
    build_base_event("answer", payload)
}



    // =============================================
    // ===============   Estas no van ahora, luego las saco   ====================
    // =============================================


/// Función auxiliar: construir respuesta de error
pub fn build_error_message(reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), "error".to_string());
    payload.insert("reason".to_string(), reason.to_string());
    Message::from_parts("error", payload)
}

/// Función auxiliar: construir respuesta de login
pub fn build_login_response_(user_id: u64) -> Message {
    let mut response_payload = HashMap::new();
    response_payload.insert("status".to_string(), "ok".to_string());
    response_payload.insert("id".to_string(), user_id.to_string());
    Message::from_parts("login", response_payload)
}

pub fn build_call_message(from_id: u64, from_username: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("from_id".to_string(), from_id.to_string());
    payload.insert("from_username".to_string(), from_username.to_string());
    Message::from_parts("call", payload)
}


// Construir la respuesta al usuario que hizo la llamada
pub fn build_call_ack(target_id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), "ok".to_string());
    payload.insert("target_id".to_string(), target_id.to_string());
    Message::from_parts("call_ack", payload)
}

