use roomrtc::protocol::io::read_until_delimiter;
use roomrtc::protocol::peer_server::decode_message;
use roomrtc::signaling_mock::server::SignalingServer;
use std::io::{BufReader, Error as IoError};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

fn main() {
    roomrtc::signaling_server::signaling_server::main();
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
                if let Ok(mut srv) = server.lock()
                    && let Err(e) = srv.handle_message(msg, &peer_addr) {
                        eprintln!("Error manejando mensaje de {}: {}", peer_addr, e);
                }
            }
            Err(_) => eprintln!("Mensaje malformado"),
        }
    }

    Ok(())
}
