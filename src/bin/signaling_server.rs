use roomrtc::protocol::io::read_until_delimiter;
use roomrtc::protocol::peer_server::decode_message;
use roomrtc::signaling_mock::server::SignalingServer;
use std::io::{BufReader, Error as IoError};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

fn main() {
    if let Err(e) = run() {
        let _ = eprintln!("Error: {}", e);
    }
}

fn run() -> Result<(), IoError> {
    let listener = TcpListener::bind("0.0.0.0:9000")?;
    let server = Arc::new(Mutex::new(SignalingServer::new()));

    for stream_result in listener.incoming() {
        match stream_result {
            Ok(stream) => {
                let server_clone = Arc::clone(&server);
                thread::spawn(move || {
                    if let Err(e) = accept_peer(stream, server_clone) {
                        eprintln!("Error en peer: {}", e);
                    }
                });
            }
            Err(e) => eprintln!("Error aceptando conexión: {}", e),
        }
    }

    Ok(())
}

fn accept_peer(stream: TcpStream, server: Arc<Mutex<SignalingServer>>) -> Result<(), IoError> {
    let peer_addr = stream
        .peer_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "<desconocido>".to_string());

    // Agregamos la conexión al servidor
    if let Ok(mut srv) = server.lock() {
        srv.add_connection(&peer_addr, stream.try_clone()?);
    }

    // Procesamos los mensajes del peer
    peer_message_loop(stream, server, peer_addr)
}

fn peer_message_loop(
    stream: TcpStream,
    server: Arc<Mutex<SignalingServer>>,
    peer_addr: String,
) -> Result<(), IoError> {
    let mut reader = BufReader::new(stream);

    loop {
        let message_opt = read_until_delimiter(&mut reader, "|\n")?;
        let message = match message_opt {
            Some(m) => m,
            None => {
                break; // Fin de la conexión
            }
        };
        match decode_message(&(message + "|\n")) {
            Ok(msg) => {
                if let Ok(mut srv) = server.lock() {
                    if let Err(e) = srv.handle_message(msg, &peer_addr) {
                        eprintln!("Error manejando mensaje de {}: {}", peer_addr, e);
                    }
                }
            }
            Err(_) => eprintln!("Mensaje malformado"),
        }
    }

    Ok(())
}
