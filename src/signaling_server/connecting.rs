use std::io::{BufReader, BufWriter};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock};
use std::thread;
use std::io::{BufRead};
use crate::signaling_server::client_handler::{
    receive_message,
    validate_message_type,
    send_response_to_client,
    should_exit_loop,
};
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::event_c::Event;

use crate::protocol::message::Message;
use std::sync::mpsc::Receiver;
use std::sync::mpsc;
use std::sync::mpsc::Sender;
use crate::protocol::responses::build_error_message;

/// Loop que escucha el canal rx y envía cada mensaje al cliente.
pub fn client_writer_loop(mut writer: BufWriter<TcpStream>, rx: Receiver<Message>) {
    for msg in rx {
        if let Err(_e) = send_response_to_client(&mut writer, &msg) {
            break;
        }
    }
}

pub fn accept_loop(
    state: Arc<RwLock<ServerState>>,
) -> Result<(), ServerError> {
    let listener = TcpListener::bind("0.0.0.0:9000")
        .map_err(ServerError::TcpBindError)?;
    for stream in listener.incoming() {
        match stream {
            Ok(socket) => {
                let state_clone = Arc::clone(&state);
                thread::spawn(move || {
                    if let Err(e) = handle_client(socket, state_clone) {
                        eprintln!("Error en cliente: {}", e);
                    }
                });
            }
            Err(e) => return Err(ServerError::TcpAcceptError(e)),
        }
    }

    Ok(())
}

/// Maneja un cliente individual.
pub fn handle_client(
    socket: TcpStream,
    state: Arc<RwLock<ServerState>>,
) -> Result<(), ServerError> {
    let (tx, rx) = mpsc::channel::<Message>();
    let client_tx = Arc::new(tx);
    let reader_socket = socket.try_clone()?;
    let mut reader = BufReader::new(reader_socket);
    let writer = BufWriter::new(socket);
    let writer_thread = thread::spawn(move || client_writer_loop(writer, rx));

    if !login_register_loop(&mut reader, &client_tx, &state) {
        return Ok(());
    }
    message_loop(&mut reader, &client_tx, &state);
    drop(client_tx);
    writer_thread.join().ok();
    Ok(())
}

/// Loop que maneja login y registro de un cliente.
pub fn login_register_loop<R: BufRead>(
    reader: &mut R,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
) -> bool {
    loop {
        let msg = match receive_message(reader, resp_tx) {
            Some(m) => m,
            None => return false,
        };

        if !validate_message_type(resp_tx, &msg) {
            continue;
        }
        let event = Event::new_from_login_phase(msg, Arc::clone(resp_tx));
        let response = event.execute_login_or_register(state);
        let should_exit = should_exit_loop(event.message(), &response);
        if resp_tx.send(response).is_err() {
            return false;
        }
        if should_exit {
            return true;
        }
    }
}

/// Loop principal de mensajes luego del login.

pub fn message_loop<R: BufRead>(
    reader: &mut R,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
) {
    loop {
        let msg = match receive_message(reader, resp_tx) {
            Some(m) => m,
            None => return,
        };
        let client_id = match msg.get_client_id() {
            Ok(id) => id,
            Err(_) => {
                let _ = resp_tx.send(build_error_message("Missing or invalid client id"));
                continue;
            }
        };
        let event = Event::new_from_client_message(msg, client_id, Arc::clone(resp_tx));
        let response = event.execute(state);
        let _ = resp_tx.send(response);
    }
}
