use crate::config::init::config;
use crate::user_storage::FileError;
use crate::logger::logger::SimpleLogger;

pub fn load_int(section: &str, key: &str) -> Result<u64, FileError> {
    let cfg = config().map_err(|_| {
        let logger = SimpleLogger::new("Config_LoadInt", "config.log");
        logger.error("Configuración no inicializada");
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg
        .get(section, key)
        .ok_or_else(|| {
            let logger = SimpleLogger::new("Config_LoadInt", "config.log");
            logger.error(&format!("Valor de configuración faltante: {}.{}", section, key));
            FileError::InvalidLine(format!("Missing {}.{}", section, key))
        })?;

    val_str
        .parse::<u64>()
        .map_err(|_| {
            let logger = SimpleLogger::new("Config_LoadInt", "config.log");
            logger.error(&format!("El valor de configuración {}.{} debe ser un entero, se obtuvo: {}", section, key, val_str));
            FileError::InvalidLine(format!("{}.{} must be an integer", section, key))
        })
}

pub fn load_string(section: &str, key: &str) -> Result<String, FileError> {
    let cfg = config().map_err(|_| {
        let logger = SimpleLogger::new("Config_LoadString", "config.log");
        logger.error("Configuración no inicializada");
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg
        .get(section, key)
        .ok_or_else(|| {
            let logger = SimpleLogger::new("Config_LoadString", "config.log");
            logger.error(&format!("Valor de configuración faltante: {}.{}", section, key));
            FileError::InvalidLine(format!("Missing {}.{}", section, key))
        })?;

    Ok(val_str.to_string())
}