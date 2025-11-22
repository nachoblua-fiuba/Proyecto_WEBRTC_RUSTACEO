use crate::signaling_server::client_handler::{
    cleanup_client, cleanup_user_on_disconnect, extract_user_id, receive_message,
    send_response_to_client, should_exit_loop, validate_message_type,
};
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::event_c::Event;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::tls_stream::TlsStream;
use std::io::{BufRead, BufReader, BufWriter};
use std::net::TcpListener;
use std::sync::{Arc, RwLock};
use std::thread; // Importar desde el módulo

use crate::protocol::message::Message;
use crate::protocol::responses::build_ack;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use rustls::ServerConnection;

/// Loop que escucha el canal rx y envía cada mensaje al cliente.
pub fn client_writer_loop(mut writer: BufWriter<TlsStream>, rx: Receiver<Message>) {
    for msg in rx {
        if let Err(_e) = send_response_to_client(&mut writer, &msg) {
            break;
        }
    }
}

pub fn accept_loop(
    state: Arc<RwLock<ServerState>>,
    tls_config: Arc<rustls::ServerConfig>,
) -> Result<(), ServerError> {
    let listener = TcpListener::bind("0.0.0.0:9000").map_err(ServerError::TcpBindError)?;

    for stream in listener.incoming() {
        match stream {
            Ok(socket) => {
                let state_clone = Arc::clone(&state);
                let config = Arc::clone(&tls_config);

                thread::spawn(move || {
                    // Crear conexión TLS
                    let connection = match ServerConnection::new(config) {
                        Ok(conn) => conn,
                        Err(e) => {
                            eprintln!("Error creando conexión TLS: {}", e);
                            return;
                        }
                    };

                    let tls_stream = TlsStream::new(connection, socket);

                    if let Err(e) = handle_client(tls_stream, state_clone) {
                        eprintln!("Error en cliente: {}", e);
                    }
                });
            }
            Err(e) => return Err(ServerError::TcpAcceptError(e)),
        }
    }

    Ok(())
}

pub fn handle_client(
    tls_stream: TlsStream,
    state: Arc<RwLock<ServerState>>,
) -> Result<(), ServerError> {
    let (tx, rx) = mpsc::channel::<Message>();
    let client_tx = Arc::new(tx);

    // Para manejar lectura y escritura en el mismo stream TLS,
    // necesitamos usar el mismo stream en ambos hilos o reorganizar la lógica
    let reader_stream = tls_stream;
    let writer_stream = reader_stream
        .try_clone()
        .map_err(|e| ServerError::Other(format!("Failed to clone TLS stream: {}", e)))?;

    let mut reader = BufReader::new(reader_stream);
    let writer = BufWriter::new(writer_stream);

    let writer_thread = thread::spawn(move || client_writer_loop(writer, rx));

    let user_id = match login_register_loop(&mut reader, &client_tx, &state) {
        Some(id) => id,
        None => {
            cleanup_client(Arc::clone(&client_tx), writer_thread);
            return Ok(());
        }
    };
    message_loop(&mut reader, &client_tx, &state, user_id);
    cleanup_client(client_tx, writer_thread);
    Ok(())
}

pub fn login_register_loop<R: BufRead>(
    reader: &mut R,
    resp_tx: &Arc<Sender<Message>>,
    state: &Arc<RwLock<ServerState>>,
) -> Option<u64> {
    loop {
        let msg = match receive_message(reader, resp_tx) {
            Some(m) => m,
            None => return None,
        };
        if !validate_message_type(resp_tx, &msg) {
            continue;
        }
        let event = Event::new_from_login_phase(msg, Arc::clone(resp_tx));
        let response = event.execute_login_or_register(state);
        let should_exit = should_exit_loop(event.message(), &response);
        if resp_tx.send(response.clone()).is_err() {
            return None;
        }
        if should_exit {
            return extract_user_id(&response);
        }
    }
}

/// Loop principal de mensajes luego del login.
pub fn message_loop<R: BufRead>(
    reader: &mut R,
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
