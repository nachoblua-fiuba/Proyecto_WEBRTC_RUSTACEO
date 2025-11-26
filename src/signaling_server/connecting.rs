use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock};
use std::thread;
use crate::signaling_server::client_handler::{
    receive_message,
    validate_message_type,
    send_response_to_client,
    should_exit_loop, extract_user_id,
    cleanup_user_on_disconnect,
    receive_message_login,
};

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

fn receive_channel(stream: &mut TlsStream, rx: &Receiver<Message>) {
    loop {
        match rx.try_recv() {
            Ok(msg) => {
                if let Err(e) = send_response_to_client(stream, &msg) {
                    eprintln!("❌ [WRITER] Error enviando: {}", e);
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
    let mut tls_stream = TlsStream::new(tls_conn, socket);

    let (tx, rx) = mpsc::channel::<Message>();
    let client_tx = Arc::new(tx);

    let user_id = match login_register_loop(&mut tls_stream, &client_tx, &state) {
        Some(id) => id,
        None => {
            return Ok(());
        }
    };
    message_loop(&mut tls_stream, &client_tx, &state, user_id, &rx);
    Ok(())
}


pub fn login_register_loop(
    stream: &mut TlsStream,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
) -> Option<u64> {
    loop {
        println!("Hasta aca llegue 7");
        let msg = match receive_message_login(stream) {
            Some(m) => m,
            None => return None,
        };
        println!("Hasta aca llegue 8");
        if !validate_message_type(stream, &msg) {
            continue;
        }
        let event = Event::new_from_login_phase(msg, Arc::clone(resp_tx));
        println!("Hasta aca llegue 10");
        let response = event.execute_login_or_register(state);
        println!("Hasta aca llegue 11");
        let should_exit = should_exit_loop(event.message(), &response);
        println!("Hasta aca llegue 12");
        if let Err(e) = send_response_to_client(stream, &response) {
            eprintln!("❌ [WRITER] Error enviando: {}", e);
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
    stream: &mut TlsStream,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
    client_id: u64,
    rx: &Receiver<Message>, 
) {
    let _ = stream.set_nonblocking();
    let mut line_buffer = String::new();
    loop {
        let msg_opt = receive_message(stream, resp_tx, &mut line_buffer);
        let msg = match msg_opt {
            Some(m) => m,
            None => {
                if stream.is_closed() {
                    cleanup_user_on_disconnect(client_id, state);
                    return;
                }
                receive_channel(stream, &rx);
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
            let _ = resp_tx.send(build_ack("error", "Client ID mismatch"));
            continue;
        }
        let event = Event::new_from_client_message(msg, client_id, Arc::clone(resp_tx));
        let response = event.execute(state);
        let _ = resp_tx.send(response);
        receive_channel(stream, &rx);
    }
}
