use std::collections::HashMap;
use crate::protocol::message::Message;

pub fn build_ack(status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("ack", payload)
}

/// Construye la respuesta del servidor al REGISTER.
pub fn build_register_response_(status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("register", payload)
}

/// Respuesta del servidor a un LOGIN.
///
/// status: "ok" o "error"
/// id: id numérico del usuario si status="ok", sino ""
/// reason: "" si ok, o motivo del error
pub fn build_login_response_(status: &str, id: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("id".to_string(), id.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("login", payload)
}

/// Respuesta del servidor a un LOGOUT.
///
/// status: "ok" o "error"
/// reason: vacío si ok, o descripción del error.
pub fn build_logout_response_(status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());

    Message::from_parts("logout", payload)
}

/// Notificación enviada al target de la llamada.
pub fn build_incoming_call(from_id: u64, from_username: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("id".to_string(), from_id.to_string());
    payload.insert("username".to_string(), from_username.to_string());
    Message::from_parts("call", payload)
}

/// Mensaje enviado al target (el que inició la llamada).
/// Contiene la sdp (o vacío si rechazó) y el username del que responde.
pub fn build_incoming_reply(sdp: &str, username: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("sdp".to_string(), sdp.to_string());
    payload.insert("username".to_string(), username.to_string());
    Message::from_parts("reply", payload)
}

/// Mensaje hacia el target con el SDP answer.
pub fn build_incoming_answer(sdp: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("sdp".to_string(), sdp.to_string());
    Message::from_parts("answer", payload)
}

/// Respuesta del servidor al mensaje bye enviado por un peer.
pub fn build_bye_response(status: &str, reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), status.to_string());
    payload.insert("reason".to_string(), reason.to_string());
    Message::from_parts("bye", payload)
}


    // =============================================
    // ===============   Estas no van ahora, luego las saco   ====================
    // =============================================


/// Función auxiliar: construir respuesta de register
pub fn build_register_response(user_id: u64) -> Message {
    let mut response_payload = HashMap::new();
    response_payload.insert("status".to_string(), "ok".to_string());
    response_payload.insert("id".to_string(), user_id.to_string());
    Message::from_parts("register", response_payload)
}

/// Función auxiliar: construir respuesta de error
pub fn build_error_message(reason: &str) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), "error".to_string());
    payload.insert("reason".to_string(), reason.to_string());
    Message::from_parts("error", payload)
}

/// Función auxiliar: construir respuesta de login
pub fn build_login_response(user_id: u64) -> Message {
    let mut response_payload = HashMap::new();
    response_payload.insert("status".to_string(), "ok".to_string());
    response_payload.insert("id".to_string(), user_id.to_string());
    Message::from_parts("login", response_payload)
}

/// Función auxiliar: construir respuesta de logout
pub fn build_logout_response(user_id: u64) -> Message {
    let mut payload = HashMap::new();
    payload.insert("status".to_string(), "ok".to_string());
    payload.insert("id".to_string(), user_id.to_string());
    Message::from_parts("logout", payload)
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

