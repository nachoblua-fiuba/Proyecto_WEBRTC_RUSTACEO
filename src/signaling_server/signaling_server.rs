use std::sync::{Arc, RwLock};
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::connecting::{accept_loop};
use crate::user_storage::file;
use crate::signaling_server::tls_config::{load_tls_config};

pub fn main() {
    if let Err(e) = run() {
        eprintln!("Error: {}", e);
    }
}

pub fn run() -> Result<(), ServerError> {
    let state = Arc::new(RwLock::new(ServerState::new()));
    load_users_into_state(&state)?;
    println!("Hasta aca llegue 1");
    let tls_config = load_tls_config("src/certificates/server.pem", "src/certificates/server-key.pem")?;
    println!("Hasta aca llegue 2");
    accept_loop(Arc::clone(&state), tls_config)?;
    println!("Hasta aca llegue 3");

    Ok(())
}

/// Carga los usuarios desde el archivo y los agrega al ServerState
pub fn load_users_into_state(state: &Arc<RwLock<ServerState>>) -> Result<(), ServerError> {
    let users_map = file::load_users()?;
    let mut state_w = state.write().map_err(|e| {
        ServerError::Other(format!("Failed to acquire write lock: {}", e))
    })?;
    for (_, user) in users_map {
        state_w.add_user(user);
    }
    Ok(())
}