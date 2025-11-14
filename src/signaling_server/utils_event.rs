// utils_event.rs
use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock};

use std::collections::HashMap;
use crate::signaling_server::server_entities::{User, UserState};
use crate::signaling_server::send_error::SendError;
use crate::signaling_server::event_c::Event;
use crate::protocol::message::Message;
use crate::protocol::responses::{build_base_ack, build_error_message};

pub fn get_username_password<'a>(
    payload: &'a HashMap<String, String>,
) -> Result<(&'a str, &'a str), &'static str> {
    let username = payload.get("username")
        .map(|s| s.as_str())
        .ok_or("Missing username")?;
    let password = payload.get("password")
        .map(|s| s.as_str())
        .ok_or("Missing password")?;

    Ok((username, password))
}

/// Verifica si un username ya existe (ya tenemos &mut ServerState)
pub fn username_exists_locked(state: &ServerState, username: &str) -> bool {
    state.get_users().any(|u| u.get_username() == username)
}


/// Valida el login: existe el usuario, está desconectado y la contraseña es correcta.
/// Devuelve Ok(user_id) si todo es correcto, Err(mensaje_error) en caso contrario.
pub fn validate_login_locked(state: &ServerState, username: &str, password: &str) -> Result<u64, &'static str> {
    let user = match state.get_users().find(|u| u.get_username() == username) {
        Some(u) => u,
        None => return Err("User does not exist"),
    };
    if *user.get_state() != UserState::Disconnected {
        return Err("User already logged in");
    }
    if user.get_password() != password {
        return Err("Invalid password");
    }

    Ok(user.get_id())
}

/// Función auxiliar: buscar usuario por username
pub fn get_user_by_username_locked<'a>(state: &'a ServerState, username: &str) -> Option<&'a User> {
    state.get_users().find(|u| u.get_username() == username)
}

pub fn parse_user_id_from_payload(payload: &HashMap<String, String>) -> Option<u64> {
    payload.get("id")?.parse::<u64>().ok()
}

/// Construye el payload de todos los usuarios con su estado.
/// Devuelve un HashMap<user_id, "username:state">
pub fn build_users_payload(state: &ServerState) -> HashMap<String, String> {
    let mut payload = HashMap::new();
    for user in state.get_users() {
        let value = format!(
            "{}:{}",
            user.get_username(),
            match *user.get_state() {
                UserState::Connected => "connected",
                UserState::Disconnected => "disconnected",
                UserState::Busy => "busy",
            }
        );
        payload.insert(user.get_id().to_string(), value);
    }
    payload
}

// Extrae el target_id del payload
pub fn get_target_id_from_payload(event: &Event) -> Option<u64> {
    let payload = event.message().get_payload();
    match payload.get("target_id") {
        Some(s) => match s.parse::<u64>() {
            Ok(id) => Some(id),
            Err(_) => {
                event.send_error("Invalid target_id");
                None
            }
        },
        None => {
            event.send_error("Missing target_id");
            None
        }
    }
}

// Envío al target con el nuevo patrón
pub fn send_to_target(
    state: &Arc<RwLock<ServerState>>,
    target_id: u64,
    msg: Message,
    msg_type: &str,
) -> Result<(), Message> {
    let state_r = state.read().map_err(|_| build_base_ack(msg_type, "error", "Failed to acquire read lock"))?;
    if let Some(tx) = state_r.get_connection(target_id) {
        tx.send(msg)
            .map_err(|_| build_base_ack(msg_type, "error", "Failed to send message"))?;
        Ok(())
    } else {
        Err(build_base_ack(msg_type, "error", "Target not connected"))
    }
}

/// Devuelve (caller_username, target_username) si ambos son válidos y target conectado.
/// Envía error al caller y retorna None si falla alguna verificación.
pub fn get_caller_and_target_usernames(
    state: &ServerState,  // recibe referencia al ServerState ya bloqueado
    caller_id: u64,
    target_id: u64,
) -> Option<(String, String)> {
    let caller_username = state.get_user(caller_id)?.get_username().to_string();
    let target_username = state.get_user(target_id)?.get_username().to_string();
    Some((caller_username, target_username))
}

pub fn check_username_available(
    state: &Arc<RwLock<ServerState>>,
    username: &str,
    msg_type: &str,      
) -> Result<(), Message> {
    let state_r = match state.read() {
        Ok(lock) => lock,
        Err(_) => {
            return Err(build_base_ack(
                msg_type,
                "error",
                "Failed to acquire read lock",
            ))
        }
    };
    if username_exists_locked(&state_r, username) {
        return Err(build_base_ack(
            msg_type,
            "error",
            "Username already exists",
        ));
    }
    Ok(())
}

pub fn validate_login(state: &Arc<RwLock<ServerState>>, username: &str, password: &str) -> Result<u64, Message> {
    let state_r = match state.read() {
        Ok(lock) => lock,
        Err(_) => return Err(build_error_message("Failed to acquire read lock")),
    };

    match validate_login_locked(&state_r, username, password) {
        Ok(id) => Ok(id),
        Err(reason) => Err(build_error_message(reason)),
    }
}


pub fn get_ids_and_usernames(
    event: &Event,
    state: &Arc<RwLock<ServerState>>,
    msg_type: &str,
) -> Result<(u64, u64, String, String), Message> {
    let caller_id = event.client_id().ok_or_else(|| build_base_ack(msg_type, "error", "Caller ID missing"))?;
    let target_id = get_target_id_from_payload(event).ok_or_else(|| build_base_ack(msg_type, "error", "Target ID missing"))?;

    let state_r = state.read().map_err(|_| build_base_ack(msg_type, "error", "Failed to acquire read lock"))?;
    let (caller_username, target_username) =
        get_caller_and_target_usernames(&state_r, caller_id, target_id)
            .ok_or_else(|| build_base_ack(msg_type, "error", "Caller or target user not found"))?;
    
    Ok((caller_id, target_id, caller_username, target_username))
}

pub fn verify_users_connected(
    state: &Arc<RwLock<ServerState>>,
    caller_id: u64,
    target_id: u64,
    msg_type: &str,
) -> Result<(), Message> {
    let state_r = state.read().map_err(|_| build_base_ack(msg_type, "error", "Failed to acquire read lock"))?;
    if !state_r.is_user_connected(caller_id) {
        return Err(build_base_ack(msg_type, "error", "Caller not connected"));
    }
    if !state_r.is_user_connected(target_id) {
        return Err(build_base_ack(msg_type, "error", "Target not connected"));
    }
    Ok(())
}