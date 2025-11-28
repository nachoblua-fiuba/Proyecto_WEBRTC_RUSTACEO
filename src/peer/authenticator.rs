use crate::peer::errors::PeerError;
use crate::protocol::message::Message;
use crate::protocol::senders::build_register_login_message;
use std::io::{BufRead, BufReader, Write};
use crate::peer::tls_config;
use std::sync::Arc;
use rustls::{ClientConnection, StreamOwned};
use std::net::TcpStream;
use std::io::ErrorKind;
use std::collections::HashMap;

pub enum ProcessedEvent {
    Users(HashMap<u64, (String, String)>),
    Call(u64, String),
}
pub struct TlsAuthClient {
    stream: BufReader<StreamOwned<ClientConnection, TcpStream>>,
}

impl TlsAuthClient {
    /// Conecta al servidor de signaling con TLS
    pub fn connect(ip: &str, port: u16, ca_cert_path: &str) -> Result<Self, PeerError> {
        let addr = format!("{ip}:{port}");
        
        // Conectar TCP
        let stream = TcpStream::connect(&addr)
            .map_err(|e| PeerError::ConnectionError(
                format!("No se pudo conectar al servidor de signaling en {addr}: {e}")
            ))?;

        // Cargar configuración TLS
        let tls_config = tls_config::load_tls_config(ca_cert_path)
            .map_err(|e| PeerError::ConnectionError(
                format!("Error cargando configuración TLS: {e}")
            ))?;

        // Crear conexión TLS
        let server_name = rustls::ServerName::try_from("localhost")  // Hardcodeado temporalmente
            .map_err(|_| PeerError::ConnectionError("Invalid server name".into()))?;

        let tls_conn = ClientConnection::new(Arc::clone(&tls_config), server_name)
            .map_err(|e| PeerError::ConnectionError(
                format!("Error creando conexión TLS: {e}")
            ))?;

        // Crear stream TLS (el handshake se completa automáticamente en la primera I/O)
        let tls_stream = StreamOwned::new(tls_conn, stream);
        let buffered_stream = BufReader::new(tls_stream);

        Ok(Self { stream: buffered_stream })
    }

    pub fn set_non_blocking(&mut self) -> Result<(), PeerError> {
        self.stream
            .get_mut()     
            .sock          
            .set_nonblocking(true)
            .map_err(|e| PeerError::SignalingError(e.to_string()))?;
            
        Ok(())
    }


    /// Envía un Message y espera una respuesta (una línea).
    pub fn send_and_receive(&mut self, msg: &Message) -> Result<Message, PeerError> {
        println!("LLEGUE A SEND AND RECEIVE");
        let encoded = msg.encode() + "\n";
        println!("1 {}", encoded);
        self.stream.get_mut()
            .write_all(encoded.as_bytes())
            .map_err(|e| PeerError::ConnectionError(
                format!("Error enviando datos TLS: {e}")
            ))?;
        println!("2");
        self.stream.get_mut()
            .flush()
            .map_err(|e| PeerError::ConnectionError(
                format!("Error haciendo flush TLS: {e}")
            ))?;
        println!("3");
        // Leer respuesta usando el BufReader persistente
        let mut line = String::new();
        self.stream
            .read_line(&mut line)
            .map_err(|e| PeerError::ConnectionError(
                format!("Error leyendo respuesta TLS: {e}")
            ))?;
            println!("4");
        Message::new(&line)
            .map_err(|e| PeerError::SignalingError(
                format!("Error parseando mensaje: {e}")
            ))
    }

    pub fn send_message(&mut self, msg: &Message) -> Result<(), PeerError> {
        let encoded = msg.encode() + "\n";

        self.stream.get_mut()
            .write_all(encoded.as_bytes())
            .map_err(|e| PeerError::ConnectionError(
                format!("Error enviando datos TLS: {e}")
            ))?;
        
        self.stream.get_mut()
            .flush()
            .map_err(|e| PeerError::ConnectionError(
                format!("Error haciendo flush TLS: {e}")
            ))?;

        Ok(())
    }

    pub fn receive_event(&mut self) -> Result<Message, PeerError> {
        let mut line = String::new();
        self.stream
            .read_line(&mut line)
            .map_err(|e| PeerError::ConnectionError(
                format!("Error leyendo evento TLS: {e}")
            ))?;

        if line.is_empty() {
            return Err(PeerError::ConnectionError("Conexión TLS cerrada".into()));
        }

        Message::new(&line)
            .map_err(|e| PeerError::SignalingError(
                format!("Error parseando evento: {e}")
            ))
    }

    pub fn get_event(&mut self) -> Result<Option<ProcessedEvent>, PeerError>  {
        let mut line = String::new();

        match self.stream.read_line(&mut line) {
            Ok(0) => {
                return Err(PeerError::ConnectionError("closed".into()));
            }
            Ok(_) => {
                let msg = Message::new(&line)?;
                let event = self.process_event(&msg)?;
                return Ok(Some(event));
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                return Ok(None);
            }
            Err(e) => {
                return Err(PeerError::ConnectionError(format!("read error: {}", e)));
            }
        }
    }

    pub fn process_users(response: &Message) -> Result<HashMap<u64, (String, String)>, PeerError> {
        let response_type = response.get_type();

        if response_type != "users" && response_type != "ack" {
            return Err(PeerError::SignalingError(
                format!(
                    "Respuesta inesperada del servidor en users: tipo='{}', contenido='{}'",
                    response_type,
                    response.encode()
                )
            ));
        }
        let mut users = HashMap::new();
        for (key, value) in response.get_payload() {
            if key == "command" || key == "status" || key == "reason" {
                continue;
            }
            if let Ok(uid) = key.parse::<u64>() {
                let parts: Vec<&str> = value.split(':').collect();
                if parts.len() == 2 {
                    users.insert(uid, (parts[0].to_string(), parts[1].to_string()));
                }
            }
        }

        Ok(users)
    }

    pub fn process_call(event: &Message) -> Result<(u64, String), PeerError> {
        let command = event.get("command");
        if command != Some(&"call".to_string()) {
            return Err(PeerError::SignalingError(
                "Evento recibido no es un 'call'".into(),
            ));
        }
        let caller_id = event
            .get("id")
            .ok_or_else(|| PeerError::SignalingError("Call sin id".into()))?
            .parse::<u64>()
            .map_err(|_| PeerError::SignalingError("ID inválido".into()))?;
        let username = event
            .get("username")
            .ok_or_else(|| PeerError::SignalingError("Call sin username".into()))?
            .clone();
        Ok((caller_id, username))
    }

    pub fn process_event(&mut self, msg: &Message) -> Result<ProcessedEvent, PeerError> {
        match msg.get_type().as_str() {
            "users" | "ack" => {
                let users = Self::process_users(msg)?;
                Ok(ProcessedEvent::Users(users))
            }
            "event" => {
                // Si no es un call, devolvemos error
                if msg.get("command") != Some(&"call".to_string()) {
                    return Err(PeerError::SignalingError(
                        "Evento 'event' desconocido (no es 'call')".into(),
                    ));
                }

                let (caller_id, username) = Self::process_call(msg)?;
                Ok(ProcessedEvent::Call(caller_id, username))
            }
            other => Err(PeerError::SignalingError(
                format!("Tipo de mensaje inesperado en process_event: '{}'", other),
            )),
        }
    }

    pub fn register(&mut self, username: &str, password: &str) -> Result<(), PeerError> {
        let msg = build_register_login_message(username, password, "register");
        println!("Paso Build");
        let response = self.send_and_receive(&msg)?;
        println!("Paso SyR {}", response);

        if response.get_type() != "ack" {
            return Err(PeerError::SignalingError(
                "Respuesta inesperada del servidor en register".into(),
            ));
        }

        match response.get("status") {
            Some(status) if status == "ok" => Ok(()),
            Some(status) => {
                let reason = response.get("reason").cloned().unwrap_or_default();
                Err(PeerError::SignalingError(format!(
                    "Register {}: {}",
                    status, reason
                )))
            }
            None => Err(PeerError::SignalingError(
                "Register sin campo status".into(),
            )),
        }
        
    }

    pub fn login(&mut self, username: &str, password: &str) -> Result<u64, PeerError> {
        let msg = build_register_login_message(username, password, "login");
        let response = self.send_and_receive(&msg)?;

        if response.get_type() != "ack" {
            return Err(PeerError::SignalingError(
                "Respuesta inesperada del servidor en login".into(),
            ));
        }

        let status = response
            .get("status")
            .ok_or_else(|| PeerError::SignalingError("Login sin campo status".into()))?;

        if status != "ok" {
            let reason = response.get("reason").cloned().unwrap_or_default();
            return Err(PeerError::SignalingError(format!(
                "Login {}: {}",
                status, reason
            )));
        }

        let id_str = response
            .get("id")
            .ok_or_else(|| PeerError::SignalingError("Login ok pero sin id".into()))?;

        let id = id_str
            .parse::<u64>()
            .map_err(|_| PeerError::SignalingError(
                "ID de usuario inválido en respuesta de login".into(),
            ))?;

        Ok(id)
    }
}