use crate::config::AppConfig;
use crate::user_storage::FileError;
use std::sync::OnceLock;
use crate::logger::logger::SimpleLogger;

pub static APP_CONFIG: OnceLock<AppConfig> = OnceLock::new();

pub fn init_config(path: &str) -> Result<(), FileError> {
    let logger = SimpleLogger::new("Config_Init", "config.log");
    
    let cfg = AppConfig::load(path).map_err(|e| {
        logger.error(&format!("Error al cargar configuración desde '{}': {}", path, e));
        e
    })?;
    
    APP_CONFIG
        .set(cfg)
        .map_err(|_| {
            logger.error("AppConfig ya estaba inicializado");
            FileError::InvalidLine("AppConfig already initialized".into())
        })?;
    
    logger.info(&format!("Configuración inicializada exitosamente desde: {}", path));
    Ok(())
}

pub fn config() -> Result<&'static AppConfig, FileError> {
    APP_CONFIG
        .get()
        .ok_or_else(|| {
            let logger = SimpleLogger::new("Config_Access", "config.log");
            logger.error("Intento de acceder a configuración antes de inicializar");
            FileError::InvalidLine("Config not initialized".into())
        })
}