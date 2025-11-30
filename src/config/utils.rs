use crate::user_storage::FileError;
use crate::config::init::config;


pub fn load_int(section: &str, key: &str) -> Result<u64, FileError> {
    let cfg = config().map_err(|_| {
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg.get(section, key)
        .ok_or_else(|| FileError::InvalidLine(format!("Missing {}.{}", section, key)))?;

    val_str.parse::<u64>()
        .map_err(|_| FileError::InvalidLine(format!("{}.{} must be an integer", section, key)))
}

pub fn load_string(section: &str, key: &str) -> Result<String, FileError> {
    let cfg = config().map_err(|_| {
        FileError::InvalidLine("Config not initialized".into())
    })?;

    let val_str = cfg.get(section, key)
        .ok_or_else(|| FileError::InvalidLine(format!("Missing {}.{}", section, key)))?;

    Ok(val_str.to_string())
}