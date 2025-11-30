use crate::config::init::init_config;
use crate::logger::logger::SimpleLogger;
use crate::signaling_server::connecting::accept_loop;
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::tls_config::load_tls_config;
use crate::user_storage::file;
use std::sync::{Arc, RwLock};

pub fn main() {
    // 1) iniciar logger
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    logger.info("Iniciando Servidor de Signaling...");

    // 2) leer argumentos
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        logger.error("Uso: signaling_server <ruta/app.conf>");
        std::process::exit(1);
    }
    let conf_path = &args[1];

    // 3) inicializar configuración global
    if let Err(e) = init_config(conf_path) {
        logger.error(&format!("Error cargando config: {}", e));
        std::process::exit(1);
    }

    // 4) iniciar servidor
    if let Err(e) = run() {
        logger.error(&format!("Error fatal en servidor: {}", e));
        std::process::exit(1);
    }

    logger.info("Servidor finalizado correctamente");
}

pub fn run() -> Result<(), ServerError> {
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    let state = Arc::new(RwLock::new(ServerState::new()));
    {
        let mut state_w = state.write()?;
        let _ = state_w.set_max_users()?;
    }

    logger.info("Cargando usuarios desde archivo...");
    load_users_into_state(&state)?;
    logger.info("Usuarios cargados correctamente");
    let tls_config = load_tls_config(
        "src/certificates/server.pem",
        "src/certificates/server-key.pem",
    )?;
    logger.info("Iniciando loop de aceptación");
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
