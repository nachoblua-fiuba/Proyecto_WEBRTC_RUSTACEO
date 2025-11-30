use std::fs::OpenOptions;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct SimpleLogger {
    component: String,
    log_file: String, // Nuevo campo para el archivo de log
}

impl SimpleLogger {
    // Constructor que acepta componente y archivo
    pub fn new(component: &str, log_file: &str) -> Self {
        // Crear directorio de logs si no existe
        let _ = std::fs::create_dir_all("logs");
        Self {
            component: component.to_string(),
            log_file: log_file.to_string(),
        }
    }

    // Constructor por defecto que usa "app.log" (para compatibilidad)
    pub fn new_default(component: &str) -> Self {
        Self::new(component, "app.log")
    }

    fn write_log(&self, level: &str, message: &str) {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();

        let log_line = format!(
            "{} [{}] [{}] {}\n",
            timestamp, level, self.component, message
        );

        // Usar el archivo específico en lugar de "app.log"
        let log_path = format!("logs/{}", self.log_file);
        if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(&log_path) {
            let _ = file.write_all(log_line.as_bytes());
        }
    }

    // Métodos simples de uso
    pub fn info(&self, message: &str) {
        self.write_log("INFO", message);
    }

    pub fn error(&self, message: &str) {
        self.write_log("ERROR", message);
    }

    pub fn warn(&self, message: &str) {
        self.write_log("WARN", message);
    }

    pub fn debug(&self, message: &str) {
        self.write_log("DEBUG", message);
    }

    // Método para crear un logger hijo con el mismo archivo
    pub fn create_child(&self, child_component: &str) -> Self {
        Self::new(child_component, &self.log_file)
    }

    pub fn clean_logs() -> std::io::Result<()> {
        let log_dir = "logs";
        if std::fs::metadata(log_dir).is_ok() {
            std::fs::remove_dir_all(log_dir)?;
        }
        // Crear directorio vacío
        std::fs::create_dir_all(log_dir)?;
        Ok(())
    }
}
