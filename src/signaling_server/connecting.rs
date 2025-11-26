use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock};
use std::thread;
use crate::signaling_server::client_handler::{
    receive_message,
    validate_message_type,
    send_response_to_client,
    should_exit_loop, extract_user_id,
    cleanup_user_on_disconnect,
};
use crate::signaling_server::client_handler::cleanup_client;
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::event_c::Event;

use crate::protocol::message::Message;
use std::sync::mpsc::Receiver;
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use crate::protocol::responses::build_ack;
use rustls::{ServerConfig, ServerConnection};
use crate::signaling_server::tls_stream::TlsStream;
use std::sync::Mutex;

/// Loop que escucha el canal rx y envía cada mensaje al cliente.
pub fn client_writer_loop(tls_stream: Arc<Mutex<TlsStream>>, rx: Receiver<Message>) {
    println!("Hasta aca llegue 200");
    for msg in rx {
        println!("Hasta aca llegue 201");
        if let Err(_e) = send_response_to_client(&tls_stream, &msg) {
            break;
        }
        println!("Hasta aca llegue 202");
    }
}

pub fn accept_loop(
    state: Arc<RwLock<ServerState>>,
    tls_config: Arc<ServerConfig>,
) -> Result<(), ServerError> {
    let listener = TcpListener::bind("0.0.0.0:9000")
        .map_err(ServerError::TcpBindError)?;
    for stream in listener.incoming() {
        match stream {
            Ok(socket) => {
                let state_clone = Arc::clone(&state);
                let tls_config_clone = Arc::clone(&tls_config);
                thread::spawn(move || {
                    if let Err(e) = handle_client(socket, state_clone, tls_config_clone) {
                        eprintln!("Error en cliente: {}", e);
                    }
                });
                println!("Hasta aca llegue 4");
            }
            Err(e) => return Err(ServerError::TcpAcceptError(e)),
        }
    }
    println!("Hasta aca llegue 104");

    Ok(())
}

pub fn handle_client(
    socket: TcpStream,
    state: Arc<RwLock<ServerState>>,
    tls_config: Arc<ServerConfig>,
) -> Result<(), ServerError> {
    let tls_conn = ServerConnection::new(Arc::clone(&tls_config))?;
    let tls_stream = TlsStream::new(tls_conn, socket);
    let tls_stream = Arc::new(Mutex::new(tls_stream));
    let (tx, rx) = mpsc::channel::<Message>();
    let client_tx = Arc::new(tx);
    let writer_stream = Arc::clone(&tls_stream);
    let writer_thread = std::thread::spawn(move || {
        client_writer_loop(writer_stream, rx);
    });
    println!("Hasta aca llegue 5");
    let user_id = match login_register_loop(&tls_stream, &client_tx, &state) {
        Some(id) => id,
        None => {
            cleanup_client(client_tx, writer_thread);
            println!("Hasta aca llegue 101");
            return Ok(());
        }
    };
    println!("Hasta aca llegue 6");
    message_loop(&tls_stream, &client_tx, &state, user_id);
    cleanup_client(client_tx, writer_thread);
    Ok(())
}


pub fn login_register_loop(
    reader: &Arc<Mutex<TlsStream>>,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
) -> Option<u64> {
    loop {
        println!("Hasta aca llegue 7");
        let msg = match receive_message(reader, resp_tx) {
            Some(m) => m,
            None => return None,
        };
        println!("Hasta aca llegue 8");
        if !validate_message_type(resp_tx, &msg) {
            continue;
        }
        let event = Event::new_from_login_phase(msg, Arc::clone(resp_tx));
        println!("Hasta aca llegue 10");
        let response = event.execute_login_or_register(state);
        println!("Hasta aca llegue 11");
        let should_exit = should_exit_loop(event.message(), &response);
        println!("Hasta aca llegue 12");
        if resp_tx.send(response.clone()).is_err() {
            return None;
        }
        if should_exit {
            return extract_user_id(&response);
        }
        println!("Hasta aca llegue 9");
    }
}

/// Loop principal de mensajes luego del login.
pub fn message_loop(
    reader: &Arc<Mutex<TlsStream>>,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
    client_id: u64,
) {
    loop {
        let msg = match receive_message(reader, resp_tx) {
            Some(m) => m,
            None => {
                cleanup_user_on_disconnect(client_id, state);
                return;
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
            let _ = resp_tx.send(build_ack("error", "Client ID mismatch"));
            continue;
        }
        let event = Event::new_from_client_message(msg, client_id, Arc::clone(resp_tx));
        let response = event.execute(state);
        let _ = resp_tx.send(response);
    }
}