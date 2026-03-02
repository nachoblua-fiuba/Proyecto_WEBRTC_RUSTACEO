use crate::config::init::config;
use crate::logging::logger::SimpleLogger;
use crate::user_storage::FileError;

pub fn load_int(section: &str, key: &str) -> Result<u64, FileError> {
    let cfg = config().map_err(|_| {
        let logger = SimpleLogger::new("Config_LoadInt", "config.log");
        logger.error("Configuración no inicializada");
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg.get(section, key).ok_or_else(|| {
        let logger = SimpleLogger::new("Config_LoadInt", "config.log");
        logger.error(&format!(
            "Valor de configuración faltante: {}.{}",
            section, key
        ));
        FileError::InvalidLine(format!("Missing {}.{}", section, key))
    })?;

    val_str.parse::<u64>().map_err(|_| {
        let logger = SimpleLogger::new("Config_LoadInt", "config.log");
        logger.error(&format!(
            "El valor de configuración {}.{} debe ser un entero, se obtuvo: {}",
            section, key, val_str
        ));
        FileError::InvalidLine(format!("{}.{} must be an integer", section, key))
    })
}

pub fn load_string(section: &str, key: &str) -> Result<String, FileError> {
    let cfg = config().map_err(|_| {
        let logger = SimpleLogger::new("Config_LoadString", "config.log");
        logger.error("Configuración no inicializada");
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg.get(section, key).ok_or_else(|| {
        let logger = SimpleLogger::new("Config_LoadString", "config.log");
        logger.error(&format!(
            "Valor de configuración faltante: {}.{}",
            section, key
        ));
        FileError::InvalidLine(format!("Missing {}.{}", section, key))
    })?;

    Ok(val_str.to_string())
}

/// carga un entero desde la config, o devuelve el valor por defecto si no esta
pub fn load_int_or_default(section: &str, key: &str, default: u64) -> u64 {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<u64>().unwrap_or(default)
}

/// carga un string desde la config, o devuelve el valor por defecto si no esta
pub fn load_string_or_default(section: &str, key: &str, default: &str) -> String {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default.to_string(),
    };

    cfg.get(section, key)
        .map(|s| s.to_string())
        .unwrap_or_else(|| default.to_string())
}

/// carga un u32 desde la config, o devuelve el valor por defecto si no esta
pub fn load_u32_or_default(section: &str, key: &str, default: u32) -> u32 {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<u32>().unwrap_or(default)
}

/// carga un usize desde la config, o devuelve el valor por defecto si no esta
pub fn load_usize_or_default(section: &str, key: &str, default: usize) -> usize {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<usize>().unwrap_or(default)
}

/// carga un u16 desde la config, o devuelve el valor por defecto si no esta
pub fn load_u16_or_default(section: &str, key: &str, default: u16) -> u16 {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<u16>().unwrap_or(default)
}

/// carga un u8 desde la config, o devuelve el valor por defecto si no esta
pub fn load_u8_or_default(section: &str, key: &str, default: u8) -> u8 {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<u8>().unwrap_or(default)
}

pub fn load_bool_or_default(section: &str, key: &str, default: bool) -> bool {
    match load_string(section, key) {
        Ok(value) => match value.trim().to_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => true,
            "false" | "0" | "no" | "off" => false,
            _ => default,
        },
        Err(_) => default,
    }
}

/// carga un f64 desde la config, o devuelve el valor por defecto si no esta
pub fn load_f64_or_default(section: &str, key: &str, default: f64) -> f64 {
    let cfg = match config() {
        Ok(c) => c,
        Err(_) => return default,
    };

    let val_str = match cfg.get(section, key) {
        Some(v) => v,
        None => return default,
    };

    val_str.parse::<f64>().unwrap_or(default)
}
