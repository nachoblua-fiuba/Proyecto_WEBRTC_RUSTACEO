//! logger asincrono que usa un thread dedicado y canales para escritura no bloqueante.
//!
//! el logger principal (LoggerBackend) corre en su propio thread y recibe mensajes
//! a traves de un canal mpsc. los clientes usan Logger que es un handle liviano
//! y clonable que solo envia mensajes al backend.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::mpsc::{self, Sender, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ========== configuracion del logger ==========

/// valores por defecto si no hay config cargada
const DEFAULT_LOG_DIR: &str = "logs";
const DEFAULT_FLUSH_INTERVAL_SECS: u64 = 2;
const DEFAULT_FLUSH_AFTER_MESSAGES: usize = 50;

/// configuracion del logger (cargada desde archivo de config)
#[derive(Clone)]
pub struct LoggerConfig {
    pub log_dir: String,
    pub flush_interval_secs: u64,
    pub flush_after_messages: usize,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            log_dir: DEFAULT_LOG_DIR.to_string(),
            flush_interval_secs: DEFAULT_FLUSH_INTERVAL_SECS,
            flush_after_messages: DEFAULT_FLUSH_AFTER_MESSAGES,
        }
    }
}

impl LoggerConfig {
    /// carga la configuracion desde el modulo config si esta disponible
    pub fn from_app_config() -> Self {
        use crate::config::init::config;
        
        let cfg = match config() {
            Ok(c) => c,
            Err(_) => return Self::default(),
        };
        
        let log_dir = cfg
            .get("logging", "log_dir")
            .map(|s| s.to_string())
            .unwrap_or_else(|| DEFAULT_LOG_DIR.to_string());
        
        let flush_interval_secs = cfg
            .get("logging", "flush_interval_secs")
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_FLUSH_INTERVAL_SECS);
        
        let flush_after_messages = cfg
            .get("logging", "flush_after_messages")
            .and_then(|s| s.parse().ok())
            .unwrap_or(DEFAULT_FLUSH_AFTER_MESSAGES);
        
        Self {
            log_dir,
            flush_interval_secs,
            flush_after_messages,
        }
    }
}

// ========== nivel de log ==========

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3,
}

impl LogLevel {
    fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Debug => "DEBUG",
            LogLevel::Info => "INFO",
            LogLevel::Warn => "WARN",
            LogLevel::Error => "ERROR",
        }
    }
}

// ========== mensaje interno ==========

struct LogMessage {
    level: LogLevel,
    component: String,
    message: String,
    file_name: String,
    timestamp_ms: u128,
}

enum BackendCommand {
    Log(LogMessage),
    Flush,
    Shutdown,
}

// ========== backend del logger (corre en su propio thread) ==========

struct LoggerBackend {
    files: HashMap<String, File>,
    min_level: LogLevel,
    messages_since_flush: usize,
    last_flush: Instant,
    config: LoggerConfig,
}

impl LoggerBackend {
    fn new(min_level: LogLevel, config: LoggerConfig) -> Self {
        // crear directorio de logs si no existe
        let _ = std::fs::create_dir_all(&config.log_dir);
        Self {
            files: HashMap::new(),
            min_level,
            messages_since_flush: 0,
            last_flush: Instant::now(),
            config,
        }
    }

    fn get_or_create_file(&mut self, file_name: &str) -> Option<&mut File> {
        if !self.files.contains_key(file_name) {
            let path = format!("{}/{}", self.config.log_dir, file_name);
            match OpenOptions::new().create(true).append(true).open(&path) {
                Ok(file) => {
                    self.files.insert(file_name.to_string(), file);
                }
                Err(_) => return None,
            }
        }
        self.files.get_mut(file_name)
    }

    fn handle_message(&mut self, msg: LogMessage) {
        // filtrar por nivel minimo
        if msg.level < self.min_level {
            return;
        }

        let log_line = format!(
            "{} [{}] [{}] {}\n",
            msg.timestamp_ms,
            msg.level.as_str(),
            msg.component,
            msg.message
        );

        if let Some(file) = self.get_or_create_file(&msg.file_name) {
            let _ = file.write_all(log_line.as_bytes());
        }

        self.messages_since_flush += 1;
    }

    /// verifica si es necesario hacer flush y lo hace si corresponde
    fn maybe_flush(&mut self) {
        let should_flush = self.messages_since_flush >= self.config.flush_after_messages
            || self.last_flush.elapsed() >= Duration::from_secs(self.config.flush_interval_secs);

        if should_flush && self.messages_since_flush > 0 {
            self.flush_all();
        }
    }

    fn flush_all(&mut self) {
        for file in self.files.values_mut() {
            let _ = file.flush();
        }
        self.messages_since_flush = 0;
        self.last_flush = Instant::now();
    }

    /// loop principal del backend con flush periodico
    fn run(mut self, rx: mpsc::Receiver<BackendCommand>) {
        let timeout = Duration::from_secs(self.config.flush_interval_secs);
        
        loop {
            match rx.recv_timeout(timeout) {
                Ok(BackendCommand::Log(msg)) => {
                    self.handle_message(msg);
                    self.maybe_flush();
                }
                Ok(BackendCommand::Flush) => self.flush_all(),
                Ok(BackendCommand::Shutdown) => {
                    self.flush_all();
                    break;
                }
                Err(RecvTimeoutError::Timeout) => {
                    // timeout sin mensajes, hacer flush si hay algo pendiente
                    if self.messages_since_flush > 0 {
                        self.flush_all();
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    // canal cerrado, salir
                    self.flush_all();
                    break;
                }
            }
        }
    }
}

// ========== handle global del logger ==========

struct LoggerHandle {
    sender: Sender<BackendCommand>,
    _thread: JoinHandle<()>,
}

static LOGGER_HANDLE: OnceLock<Arc<Mutex<Option<LoggerHandle>>>> = OnceLock::new();

fn get_global_handle() -> &'static Arc<Mutex<Option<LoggerHandle>>> {
    LOGGER_HANDLE.get_or_init(|| Arc::new(Mutex::new(None)))
}

/// inicializa el logger global con configuracion personalizada.
/// debe llamarse una vez al inicio del programa, despues de init_config().
/// si ya esta inicializado, no hace nada.
pub fn init_logger_with_config(min_level: LogLevel, config: LoggerConfig) {
    let handle = get_global_handle();
    let mut guard = handle.lock().unwrap();

    if guard.is_some() {
        return; // ya inicializado
    }

    let (tx, rx) = mpsc::channel();
    let backend = LoggerBackend::new(min_level, config);

    let thread = thread::Builder::new()
        .name("logger".to_string())
        .spawn(move || {
            backend.run(rx);
        })
        .expect("fallo al crear thread del logger");

    *guard = Some(LoggerHandle {
        sender: tx,
        _thread: thread,
    });
}

/// inicializa el logger global. debe llamarse una vez al inicio del programa.
/// si ya esta inicializado, no hace nada.
/// intenta cargar configuracion desde app config, usa defaults si no hay.
pub fn init_logger(min_level: LogLevel) {
    let config = LoggerConfig::from_app_config();
    init_logger_with_config(min_level, config);
}

/// inicializa el logger con nivel Info y configuracion desde app config
pub fn init_logger_default() {
    init_logger(LogLevel::Info);
}

/// apaga el logger y espera a que termine de escribir
pub fn shutdown_logger() {
    let handle = get_global_handle();
    let mut guard = handle.lock().unwrap();

    if let Some(h) = guard.take() {
        let _ = h.sender.send(BackendCommand::Shutdown);
        let _ = h._thread.join();
    }
}

/// fuerza flush de todos los archivos de log
pub fn flush_logger() {
    let handle = get_global_handle();
    if let Ok(guard) = handle.lock() {
        if let Some(h) = guard.as_ref() {
            let _ = h.sender.send(BackendCommand::Flush);
        }
    }
}

fn get_sender() -> Option<Sender<BackendCommand>> {
    let handle = get_global_handle();
    let guard = handle.lock().ok()?;
    guard.as_ref().map(|h| h.sender.clone())
}

// ========== logger (handle para usar en el codigo) ==========

/// logger asincrono que envia mensajes al backend a traves de un canal.
/// es clonable y muy liviano (solo contiene strings y un sender).
#[derive(Clone)]
pub struct Logger {
    component: String,
    log_file: String,
    sender: Option<Sender<BackendCommand>>,
}

impl Logger {
    /// crea un nuevo logger para el componente y archivo especificados
    pub fn new(component: &str, log_file: &str) -> Self {
        Self {
            component: component.to_string(),
            log_file: log_file.to_string(),
            sender: get_sender(),
        }
    }

    /// crea un logger con archivo por defecto "app.log"
    pub fn new_default(component: &str) -> Self {
        Self::new(component, "app.log")
    }

    /// crea un logger hijo con el mismo archivo
    pub fn create_child(&self, child_component: &str) -> Self {
        Self {
            component: child_component.to_string(),
            log_file: self.log_file.clone(),
            sender: self.sender.clone(),
        }
    }

    fn send_log(&self, level: LogLevel, message: &str) {
        let sender = match &self.sender {
            Some(s) => s,
            None => return, // logger no inicializado, ignorar
        };

        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();

        let msg = LogMessage {
            level,
            component: self.component.clone(),
            message: message.to_string(),
            file_name: self.log_file.clone(),
            timestamp_ms,
        };

        // enviar sin bloquear - si el canal esta lleno, perdemos el mensaje
        let _ = sender.send(BackendCommand::Log(msg));
    }

    pub fn debug(&self, message: &str) {
        self.send_log(LogLevel::Debug, message);
    }

    pub fn info(&self, message: &str) {
        self.send_log(LogLevel::Info, message);
    }

    pub fn warn(&self, message: &str) {
        self.send_log(LogLevel::Warn, message);
    }

    pub fn error(&self, message: &str) {
        self.send_log(LogLevel::Error, message);
    }

    /// limpia el directorio de logs (usa la ruta de config si esta disponible)
    pub fn clean_logs() -> std::io::Result<()> {
        let config = LoggerConfig::from_app_config();
        let log_dir = &config.log_dir;
        if std::fs::metadata(log_dir).is_ok() {
            std::fs::remove_dir_all(log_dir)?;
        }
        std::fs::create_dir_all(log_dir)?;
        Ok(())
    }
}

// ========== alias para compatibilidad ==========

/// alias para compatibilidad con codigo existente
pub type SimpleLogger = Logger;

// ========== tests ==========

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_logger_basic() {
        init_logger(LogLevel::Debug);

        let logger = Logger::new("test", "test.log");
        logger.info("mensaje de prueba");
        logger.debug("mensaje debug");
        logger.warn("mensaje warning");
        logger.error("mensaje error");

        // dar tiempo al thread para escribir
        thread::sleep(Duration::from_millis(100));
        flush_logger();

        // verificar que el archivo existe
        assert!(std::fs::metadata("logs/test.log").is_ok());
    }

    #[test]
    fn test_logger_child() {
        init_logger_default();

        let parent = Logger::new("parent", "child_test.log");
        let child = parent.create_child("parent::child");

        parent.info("mensaje del padre");
        child.info("mensaje del hijo");

        thread::sleep(Duration::from_millis(100));
        flush_logger();
    }
}
