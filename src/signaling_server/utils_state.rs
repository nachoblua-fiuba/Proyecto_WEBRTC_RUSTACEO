//utils_state.rs
use crate::signaling_server::server_state::ServerState;
use crate::protocol::message::Message;
use std::sync::{Arc};
use std::sync::{mpsc::Sender};
use crate::signaling_server::server_entities::{User, UserState};
use crate::user_storage::file::save_user;

pub fn next_available_user_id(state: &ServerState) -> u64 {
    match state.get_users().map(|u| u.get_id()).max() {
        Some(max_id) => max_id + 1,
        None => 1,
    }
}

pub fn add_new_user_locked(state: &mut ServerState, username: &str, password: &str) -> u64 {
    let user_id = next_available_user_id(state);
    let user = User::new(user_id, username.to_string(), password.to_string());
    state.add_user(user);
    user_id
}

pub fn persist_user_or_rollback(
    state: &mut ServerState,
    user_id: u64,
    send_error: impl Fn(&str),
) -> bool {
    let user = match state.get_user(user_id) {
        Some(u) => u,
        None => {
            send_error("User not found in state");
            return false;
        }
    };
    if let Err(e) = save_user(user) {
        state.remove_user(user_id);
        send_error(&format!("Failed to save user: {:?}. Please try again.", e));
        return false;
    }
    true
}

pub fn register_client_connection(
    state: &mut ServerState,
    user_id: u64,
    client_tx: &Arc<Sender<Message>>,
) {
    let client_tx = Arc::clone(client_tx); 
    state.set_user_state(user_id, UserState::Connected);
    state.add_connection(user_id, client_tx);
}

pub fn deregister_client_connection(state: &mut ServerState, user_id: u64) {
    state.remove_connection(user_id);
    state.mark_user_disconnected(user_id);
}

// Devuelve username si el usuario existe y está conectado
pub fn get_connected_target_username(state: &ServerState, target_id: u64) -> Option<String> {
    state.get_user(target_id).and_then(|u| {
        if *u.get_state() == UserState::Connected {
            Some(u.get_username().to_string())
        } else {
            None
        }
    })
}

// Cambia el estado del usuario que hace la llamada a Busy
pub fn set_caller_busy(state: &mut ServerState, caller_id: u64) {
    state.set_user_state(caller_id, UserState::Busy);
}

