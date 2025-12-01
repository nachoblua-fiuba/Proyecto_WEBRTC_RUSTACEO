use crate::signaling_server::client_handler::{
    cleanup_user_on_disconnect, extract_user_id, receive_message, receive_message_login,
    send_response_to_client, should_exit_loop, validate_message_type,
};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock};
use std::thread;

use crate::signaling_server::errors::ServerError;
use crate::signaling_server::event_c::Event;
use crate::signaling_server::server_state::ServerState;

use crate::logger::logger::SimpleLogger;
use crate::protocol::message::Message;
use crate::protocol::responses::build_ack;
use crate::signaling_server::tls_stream::TlsStream;
use rustls::{ServerConfig, ServerConnection};
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::time::Duration;
use crate::config::utils::load_int;
use std::thread::JoinHandle;

pub fn start_connection_monitor(
    state: Arc<RwLock<ServerState>>,
    check_interval_secs: u64
) -> (JoinHandle<()>, Sender<()>) {
    let (shutdown_tx, shutdown_rx) = mpsc::channel();
    
    let handle = thread::spawn(move || {
        let logger = SimpleLogger::new("CONNECTION_MONITOR", "server.log");
        logger.info("Monitor de conexiones iniciado");
        loop {
            match shutdown_rx.recv_timeout(Duration::from_secs(check_interval_secs)) {
                Err(mpsc::RecvTimeoutError::Timeout) => {
                }
                Ok(_) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    logger.info("Monitor de conexiones detenido");
                    break;
                }
            }
            {
                let mut state_write = match state.write() {
                    Ok(guard) => guard,
                    Err(e) => {
                        logger.error(&format!("Error obteniendo escritura del estado: {}", e));
                        continue;
                    }
                };
                let ids: Vec<u64> = state_write.get_id().cloned().collect();

                for id in ids {
                    if !state_write.is_user_connected(id) {
                        continue;
                    }

                    let exists = state_write.get_connection(id).is_some();
                    if !exists {
                        state_write.mark_user_disconnected(id);
                    }
                }
            }
        };
    });
    (handle, shutdown_tx)
}


fn receive_channel_with_timeout(stream: &mut TlsStream, rx: &Receiver<Message>, timeout: u64) {
    let logger = SimpleLogger::new("CHANNEL_RECEIVER", "server.log");
    // Intentar recibir un mensaje con timeout
    match rx.recv_timeout(Duration::from_millis(timeout)) {
        Ok(msg) => {
            if let Err(_e) = send_response_to_client(stream, &msg, &logger) {
                return;
            }
            // Vaciar todos los mensajes que hayan quedado en el canal
            while let Ok(msg) = rx.try_recv() {
                if let Err(_e) = send_response_to_client(stream, &msg, &logger) {
                    return;
                }
            }
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            // No llegaron mensajes en el timeout, simplemente salir
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            // Canal cerrado, salir
        }
    }
}
fn receive_channel(stream: &mut TlsStream, rx: &Receiver<Message>) {
    let logger = SimpleLogger::new("CHANNEL_RECEIVER", "server.log");
    loop {
        match rx.try_recv() {
            Ok(msg) => {
                if let Err(e) = send_response_to_client(stream, &msg, &logger) {
                    logger.error(&format!("[WRITER] Error enviando: {}", e));
                    break;
                }
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => break,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
        }
    }
}

pub fn accept_loop(
    state: Arc<RwLock<ServerState>>,
    tls_config: Arc<ServerConfig>,
) -> Result<(), ServerError> {
    let logger = SimpleLogger::new("ACCEPT_LOOP", "server.log");
    let listener = TcpListener::bind("0.0.0.0:9000").map_err(|e| {
        logger.error(&format!("Error binding TCP: {}", e));
        ServerError::TcpBindError(e)
    })?;
    logger.info("Servidor TLS escuchando en 0.0.0.0:9000");
    for stream in listener.incoming() {
        match stream {
            Ok(socket) => {
                let peer_addr = match socket.peer_addr() {
                    Ok(addr) => addr.to_string(),
                    Err(_) => "unknown".to_string(),
                };

                logger.info(&format!("Nueva conexión TLS desde: {}", peer_addr));

                let state_clone = Arc::clone(&state);
                let tls_config_clone = Arc::clone(&tls_config);
                thread::spawn(move || {
                    let client_logger =
                        SimpleLogger::new(&format!("CLIENT_{}", peer_addr), "server.log");
                    if let Err(e) =
                        handle_client(socket, state_clone, tls_config_clone, &client_logger)
                    {
                        client_logger.error(&format!("Error en cliente: {}", e));
                    }
                });
            }
            Err(e) => {
                logger.error(&format!("Error aceptando conexión: {}", e));
                return Err(ServerError::TcpAcceptError(e));
            }
        }
    }
    logger.info("Loop de aceptación finalizado");
    Ok(())
}

pub fn handle_client(
    socket: TcpStream,
    state: Arc<RwLock<ServerState>>,
    tls_config: Arc<ServerConfig>,
    logger: &SimpleLogger,
) -> Result<(), ServerError> {
    let tls_conn = ServerConnection::new(Arc::clone(&tls_config))?;
    let mut tls_stream = TlsStream::new(tls_conn, socket);
    logger.info("Conexión TLS establecida");
    let (tx, rx) = mpsc::channel::<Message>();
    let client_tx = Arc::new(tx);
    let user_id = match login_register_loop(&mut tls_stream, &client_tx, &state, logger) {
        Some(id) => {
            logger.info(&format!("Cliente autenticado exitosamente con ID: {}", id));
            id
        }
        None => {
            logger.warn("Cliente desconectado durante autenticación");
            return Ok(());
        }
    };
    message_loop(&mut tls_stream, &client_tx, &state, user_id, &rx, logger);
    logger.info(&format!("Usuario {} desconectado", user_id));
    Ok(())
}

pub fn login_register_loop(
    stream: &mut TlsStream,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
    logger: &SimpleLogger,
) -> Option<u64> {
    loop {
        logger.debug("Esperando mensaje de login/register...");
        let msg = match receive_message_login(stream, logger) {
            Some(m) => m,
            None => {
                logger.debug("Cliente cerró conexión durante login");
                return None;
            }
        };
        logger.debug(&format!("Mensaje recibido: {}", msg.get_type()));
        if !validate_message_type(stream, &msg, logger) {
            logger.warn("Tipo de mensaje inválido durante login");
            continue;
        }
        let event = Event::new_from_login_phase(msg, Arc::clone(resp_tx));
        logger.debug("Evento de login creado");
        let response = event.execute_login_or_register(state);
        logger.debug("Respuesta de login generada");
        let should_exit = should_exit_loop(event.message(), &response);
        if let Err(e) = send_response_to_client(stream, &response, logger) {
            logger.error(&format!("Error enviando respuesta: {}", e));
            return None;
        }
        if should_exit {
            let user_id = extract_user_id(&response);
            if let Some(id) = user_id {
                logger.debug(&format!("Login exitoso, ID: {}", id));
            }
            return user_id;
        }
        logger.debug("Continuando loop de login");
    }
}

/// Loop principal de mensajes luego del login.
pub fn message_loop(
    stream: &mut TlsStream,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
    client_id: u64,
    rx: &Receiver<Message>,
    logger: &SimpleLogger,
) {
    let timeout = match load_int("signaling", "timeout") {
        Ok(v) => v,
        Err(_) => {
            return
        }
    };
    logger.info("Configurando stream como no bloqueante");
    let _ = stream.set_nonblocking();
    let mut line_buffer = String::new();
    logger.info("Iniciando loop principal de mensajes");
    loop {
        let msg_opt = receive_message(stream, resp_tx, &mut line_buffer, logger);
        let msg = match msg_opt {
            Some(m) => m,
            None => {
                if stream.is_closed() {
                    cleanup_user_on_disconnect(client_id, state, logger);
                    return;
                }
                receive_channel_with_timeout(stream, rx, timeout);
                continue;
            }
        };
        let msg_client_id = match msg.get_client_id() {
            Ok(id) => id,
            Err(_) => {
                let _ = resp_tx.send(build_ack("error", "Missing or invalid client id"));
                continue;
            }
        };
        if msg_client_id != client_id {
            logger.warn("Client ID mismatch en mensaje");
            let _ = resp_tx.send(build_ack("error", "Client ID mismatch"));
            continue;
        }
        let event = Event::new_from_client_message(msg, client_id, Arc::clone(resp_tx));
        let response = event.execute(state);
        let _ = resp_tx.send(response);
        receive_channel(stream, rx);
    }
}
