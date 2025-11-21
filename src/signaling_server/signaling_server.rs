use crate::signaling_server::connecting::accept_loop;
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::tls_config;
use crate::user_storage::file;
use std::sync::{Arc, RwLock};

pub fn main() {
    if let Err(e) = run() {
        eprintln!("Error: {}", e);
    }
}

pub fn run() -> Result<(), ServerError> {
    let state = Arc::new(RwLock::new(ServerState::new()));

    load_users_into_state(&state)?;

    // Cargar configuración TLS
    let tls_config = tls_config::load_tls_config("cert.pem", "key.pem")
        .map_err(|e| ServerError::Other(format!("TLS config error: {:?}", e)))?;

    // Pasar ambos argumentos a accept_loop
    accept_loop(Arc::clone(&state), tls_config)?;

    Ok(())
}

/// Carga los usuarios desde el archivo y los agrega al ServerState
pub fn load_users_into_state(state: &Arc<RwLock<ServerState>>) -> Result<(), ServerError> {
    let users_map = file::load_users()?;
    let mut state_w = state
        .write()
        .map_err(|e| ServerError::Other(format!("Failed to acquire write lock: {}", e)))?;
    for (_, user) in users_map {
        state_w.add_user(user);
    }
    Ok(())
}
