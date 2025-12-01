use roomrtc::config::init::init_config;
use roomrtc::ui::ChatApp;
use std::env;
use roomrtc::logger::logger::SimpleLogger;
use roomrtc::logger::{init_logger_default, shutdown_logger};

fn main() -> Result<(), eframe::Error> {
    // inicializar logger asincrono
    init_logger_default();
    
    let _ = SimpleLogger::clean_logs();
    let logger = SimpleLogger::new("ChatApp_Main", "auth.log");
    // 1) Leer argumentos de CLI
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        logger.error(&format!("Uso {} /ruta/al/archivo.conf", args[0]));
        std::process::exit(1);
    }

    let config_path = &args[1];

    // 2) Inicializar configuración global
    if let Err(e) = init_config(config_path) {
        logger.error(&format!("Error cargando configuración: {}", e));
        std::process::exit(1);
    }

    // 3) Iniciar interface gráfica
    let options = eframe::NativeOptions {
        viewport: eframe::egui::ViewportBuilder::default()
            .with_inner_size([900.0, 700.0])
            .with_title("Chat Rustáceo"),
        ..Default::default()
    };

    eframe::run_native(
        "Chat Rustáceo",
        options,
        Box::new(|_cc| Ok(Box::new(ChatApp::default()))),
    )?;

    shutdown_logger();
    Ok(())
}
