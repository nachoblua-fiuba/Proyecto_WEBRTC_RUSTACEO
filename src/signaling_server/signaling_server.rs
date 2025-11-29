use std::sync::{Arc, RwLock};
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::connecting::{accept_loop};
use crate::user_storage::file;
use crate::signaling_server::tls_config::{load_tls_config};
use crate::logger::logger::SimpleLogger;


pub fn main() {
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    logger.info("Iniciando Servidor de Signaling...");
    if let Err(e) = run() {
        logger.error(&format!("Error fatal en servidor: {}", e));
        std::process::exit(1);
    }
    
    logger.info("Servidor finalizado correctamente");
}

pub fn run() -> Result<(), ServerError> {
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    let state = Arc::new(RwLock::new(ServerState::new()));
    logger.info("Cargando usuarios desde archivo...");
    load_users_into_state(&state)?;
    logger.info("Usuarios cargados correctamente");
    let tls_config = load_tls_config("src/certificates/server.pem", "src/certificates/server-key.pem")?;
    logger.info("Iniciando loop de aceptación");
    accept_loop(Arc::clone(&state), tls_config)?;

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