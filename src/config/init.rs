use crate::config::AppConfig;
use crate::user_storage::FileError;
use std::sync::OnceLock;

pub static APP_CONFIG: OnceLock<AppConfig> = OnceLock::new();

pub fn init_config(path: &str) -> Result<(), FileError> {
    let cfg = AppConfig::load(path)?;
    APP_CONFIG
        .set(cfg)
        .map_err(|_| FileError::InvalidLine("AppConfig already initialized".into()))?;
    Ok(())
}

pub fn config() -> Result<&'static AppConfig, FileError> {
    APP_CONFIG
        .get()
        .ok_or_else(|| FileError::InvalidLine("Config not initialized".into()))
}
