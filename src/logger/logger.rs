use std::fs::File;
use std::io::Write;
use std::sync::mpsc::{self, Sender, Receiver};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};
use std::sync::Arc;

#[derive(Debug, Clone)]
pub enum LogLevel {
    INFO,
    WARN,
    ERROR,
    DEBUG,
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            LogLevel::INFO => write!(f, "INFO"),
            LogLevel::WARN => write!(f, "WARN"),
            LogLevel::ERROR => write!(f, "ERROR"),
            LogLevel::DEBUG => write!(f, "DEBUG"),
        }
    }
}

/// Mensaje que los hilos envían al Logger Thread
#[derive(Debug)]
pub struct LogMessage {
    pub level: LogLevel,
    pub component: String,
    pub message: String,
    pub timestamp: u128,
}

/// Logger Actor - Solo existe en el hilo Logger
struct LoggerActor {
    file: File,
    receiver: Receiver<LogMessage>,
}

impl LoggerActor {
    // Crear directorio si no existe
    pub fn new(receiver: Receiver<LogMessage>, log_path: &str) -> Result<Self, std::io::Error> {
        if let Some(parent) = std::path::Path::new(log_path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        
        let file = File::create(log_path)?;
        Ok(Self { file, receiver })
    }

    /// Bucle principal del Logger Actor
    pub fn run(mut self) {
        while let Ok(msg) = self.receiver.recv() {
            let timestamp_str = format_timestamp(msg.timestamp);
            let line = format!("{} [{}] [{}] {}\n", 
                timestamp_str, msg.level, msg.component, msg.message);
            
            // ÚNICO punto de escritura al archivo
            if let Err(e) = self.file.write_all(line.as_bytes()) {
                eprintln!("FATAL LOG ERROR: Failed to write: {}", e);
                break;
            }
            
            // También imprimir en consola para debugging
            println!("{}", line.trim());
        }
        println!("[Logger Thread] Finalizado.");
    }
}

// INTERFACE PÚBLICA DEL LOGGER

/// Handle del Logger que se comparte entre hilos
#[derive(Clone)]
pub struct LoggerHandle {
    sender: Sender<LogMessage>,
    component: String,
}

impl LoggerHandle {
    pub fn new(sender: Sender<LogMessage>, component: &str) -> Self {
        Self {
            sender,
            component: component.to_string(),
        }
    }

    fn log(&self, level: LogLevel, message: &str) {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();

        let log_msg = LogMessage {
            level,
            component: self.component.clone(),
            message: message.to_string(),
            timestamp,
        };

        // Enviar de forma no bloqueante (si el logger está caído, continuamos)
        let _ = self.sender.send(log_msg);
    }

    // Métodos de conveniencia
    pub fn info(&self, message: &str) {
        self.log(LogLevel::INFO, message);
    }

    pub fn warn(&self, message: &str) {
        self.log(LogLevel::WARN, message);
    }

    pub fn error(&self, message: &str) {
        self.log(LogLevel::ERROR, message);
    }

    pub fn debug(&self, message: &str) {
        self.log(LogLevel::DEBUG, message);
    }

    // Log con formato
    pub fn infof(&self, message: &str, params: &[&str]) {
        let formatted = format_message(message, params);
        self.info(&formatted);
    }

    pub fn errorf(&self, message: &str, params: &[&str]) {
        let formatted = format_message(message, params);
        self.error(&formatted);
    }
}

/// Inicializa el sistema de logging y retorna un LoggerHandle para el componente principal
pub fn init_logging(log_path: &str, main_component: &str) -> LoggerHandle {
    let (sender, receiver) = mpsc::channel();
    
    // Iniciar el Logger Actor en un hilo dedicado
    let log_path_clone = log_path.to_string();
    thread::spawn(move || {
        match LoggerActor::new(receiver, &log_path_clone) {
            Ok(actor) => actor.run(),
            Err(e) => eprintln!("FATAL: No se pudo inicializar el logger: {}", e),
        }
    });

    LoggerHandle::new(sender, main_component)
}

// AUXILIARES


fn format_timestamp(timestamp: u128) -> String {
    let seconds = timestamp / 1000;
    let millis = timestamp % 1000;
    format!("{}.{:03}", seconds, millis)
}

fn format_message(message: &str, params: &[&str]) -> String {
    let mut result = message.to_string();
    for (i, param) in params.iter().enumerate() {
        result = result.replace(&format!("{{{}}}", i), param);
    }
    result
}

// Para uso global (opcional)
lazy_static::lazy_static! {
    static ref GLOBAL_LOGGER: std::sync::Mutex<Option<LoggerHandle>> = std::sync::Mutex::new(None);
}

/// Establecer logger global (para casos donde no se puede pasar el logger como dependencia)
pub fn set_global_logger(logger: LoggerHandle) {
    let mut global = GLOBAL_LOGGER.lock().unwrap();
    *global = Some(logger);
}

/// Obtener logger global
pub fn get_global_logger() -> Option<LoggerHandle> {
    let global = GLOBAL_LOGGER.lock().unwrap();
    global.clone()
}