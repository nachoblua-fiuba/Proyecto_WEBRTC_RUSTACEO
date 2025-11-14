use std::collections::HashMap;
use crate::protocol::message::Message;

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