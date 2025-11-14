// utils_event.rs
use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock, RwLockReadGuard};

use std::collections::HashMap;
use crate::signaling_server::server_entities::{User, UserState};
use crate::signaling_server::send_error::SendError;
use crate::signaling_server::event_c::Event;
use crate::protocol::message::Message;
use crate::protocol::responses::build_error_message;

pub fn with_read_lock<F>(
    state: &Arc<RwLock<ServerState>>,
    sender: &impl SendError,
    f: F,
    ) where
        F: FnOnce(&RwLockReadGuard<ServerState>),
    {
        match state.read() {
            Ok(lock) => f(&lock),
            Err(_) => {
                sender.send_error("Internal server error");
            }
        }
    }

pub fn with_write_lock<F>(
    state: &Arc<RwLock<ServerState>>,
    sender: &impl SendError,
    f: F,
    ) where
        F: FnOnce(&mut ServerState),
    {
        match state.write() {
            Ok(mut lock) => f(&mut lock),
            Err(_) => {
                sender.send_error("Internal server error");
            }
        }
    }

pub fn get_username_password<'a>(
    payload: &'a HashMap<String, String>,
    sender: &impl SendError,
) -> Option<(&'a str, &'a str)> {
    let username = match payload.get("username") {
        Some(u) => u.as_str(),
        None => {
            sender.send_error("Missing username");
            return None;
        }
    };
    let password = match payload.get("password") {
        Some(p) => p.as_str(),
        None => {
            sender.send_error("Missing password");
            return None;
        }
    };
    Some((username, password))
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

// Envía un mensaje a un usuario conectado
pub fn send_to_target(
    state: &Arc<RwLock<ServerState>>,
    target_id: u64,
    msg: Message,
) -> Result<(), Message> {
    let state = state.read().map_err(|_| build_error_message("Failed to acquire read lock"))?;
    if let Some(tx) = state.get_connection(target_id) {
        tx.send(msg)
            .map_err(|_| build_error_message("Failed to send message"))?;
        Ok(())
    } else {
        Err(build_error_message("Target not connected"))
    }
}

// Versión de with_read_lock que devuelve valor
pub fn with_read_lock_return<F, R>(
    state: &Arc<RwLock<ServerState>>,
    sender: &impl crate::signaling_server::send_error::SendError,
    f: F,
) -> Option<R>
where
    F: FnOnce(&ServerState) -> Option<R>,
{
    match state.read() {
        Ok(lock) => f(&lock),
        Err(_) => {
            sender.send_error("Internal server error");
            None
        }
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

pub fn verify_caller_connected(
    state: &Arc<RwLock<ServerState>>,
    caller_id: u64,
    event: &Event,
) -> Result<(), ()> {
    let caller_state = match with_read_lock_return(state, event, |state| {
        state.get_user(caller_id).map(|u| u.get_state().clone())
    }) {
        Some(s) => s,
        None => {
            event.send_error("Caller not found");
            return Err(());
        }
    };

    if caller_state != UserState::Connected {
        event.send_error("Caller is busy or disconnected");
        return Err(());
    }

    Ok(())
}

pub fn check_username_available(state: &Arc<RwLock<ServerState>>, username: &str) -> Result<(), Message> {
    let state_r = match state.read() {
        Ok(lock) => lock,
        Err(_) => return Err(build_error_message("Failed to acquire read lock")),
    };

    if username_exists_locked(&state_r, username) {
        return Err(build_error_message("Username already exists"));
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
) -> Result<(u64, u64, String, String), Message> {
    let caller_id = event.client_id().ok_or_else(|| build_error_message("Caller ID missing"))?;
    let target_id = get_target_id_from_payload(event).ok_or_else(|| build_error_message("Target ID missing"))?;

    let state_r = state.read().map_err(|_| build_error_message("Failed to acquire read lock"))?;
    let (caller_username, target_username) =
        get_caller_and_target_usernames(&state_r, caller_id, target_id)
            .ok_or_else(|| build_error_message("Caller or target user not found"))?;
    
    Ok((caller_id, target_id, caller_username, target_username))
}

pub fn verify_users_connected(
    state: &Arc<RwLock<ServerState>>,
    caller_id: u64,
    target_id: u64,
) -> Result<(), Message> {
    let state_r = state.read().map_err(|_| build_error_message("Failed to acquire read lock"))?;
    if !state_r.is_user_connected(caller_id) {
        return Err(build_error_message("Caller not connected"));
    }
    if !state_r.is_user_connected(target_id) {
        return Err(build_error_message("Target not connected"));
    }
    Ok(())
}