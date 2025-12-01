use crate::config::init::init_config;
use crate::config::utils::load_int;
use crate::logger::logger::SimpleLogger;
use crate::logger::{init_logger_default, shutdown_logger};
use crate::signaling_server::connecting::{accept_loop, start_connection_monitor};
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::tls_config::load_tls_config;
use crate::user_storage::file;
use std::sync::{Arc, RwLock};

pub fn main() {
    // inicializar logger asincrono
    init_logger_default();
    
    let _ = SimpleLogger::clean_logs();
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    logger.info("Iniciando Servidor de Signaling...");

    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        logger.error("Uso: signaling_server <ruta/app.conf>");
        std::process::exit(1);
    }
    let conf_path = &args[1];

    if let Err(e) = init_config(conf_path) {
        logger.error(&format!("Error cargando config: {}", e));
        std::process::exit(1);
    }

    if let Err(e) = run() {
        logger.error(&format!("Error fatal en servidor: {}", e));
        shutdown_logger();
        std::process::exit(1);
    }

    logger.info("Servidor finalizado correctamente");
    shutdown_logger();
}

pub fn run() -> Result<(), ServerError> {
    let logger = SimpleLogger::new("SIGNALING_SERVER", "server.log");
    
    // Crear estado del servidor
    let state = Arc::new(RwLock::new(ServerState::new()));
    {
        let mut state_w = state.write()?;
        state_w.set_max_users()?;
    }

    logger.info("Cargando usuarios desde archivo...");
    load_users_into_state(&state)?;
    logger.info("Usuarios cargados correctamente");
    
    let tls_config = load_tls_config(
        "src/certificates/server.pem",
        "src/certificates/server-key.pem",
    )?;
    logger.info("Configuración TLS cargada");
    
    let check_interval = match load_int("signaling", "connection_check_interval") {
        Ok(interval) => interval,
        Err(_) => {
            logger.warn("No se pudo cargar connection_check_interval, usando valor por defecto: 5s");
            5
        }
    };
    
    let (monitor_handle, shutdown_tx) = start_connection_monitor(
        Arc::clone(&state),
        check_interval
    );
    logger.info(&format!(
        "Monitor de conexiones iniciado (intervalo: {}s)", 
        check_interval
    ));
    
    logger.info("Iniciando loop de aceptación");
    let result = accept_loop(Arc::clone(&state), tls_config);

    logger.info("Deteniendo monitor de conexiones...");
    let _ = shutdown_tx.send(());
    let _ = monitor_handle.join();
    logger.info("Monitor de conexiones detenido");
    
    result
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
