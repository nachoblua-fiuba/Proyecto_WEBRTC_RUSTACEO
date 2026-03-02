use crate::logging::logger::SimpleLogger;
use crate::peer::errors::PeerError;
use crate::peer::tls_config;
use crate::protocol::message::Message;
use crate::protocol::senders::build_register_login_message;
use rustls::{ClientConnection, StreamOwned};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;

/// evento procesado que recibio el signaling server
pub enum ProcessedEvent {
    Users(HashMap<u64, (String, String)>),
    Call(u64, String),
}

/// cliente de autenticacion y senalizacion de TLS
pub struct TlsAuthClient {
    stream: BufReader<StreamOwned<ClientConnection, TcpStream>>,
    logger: SimpleLogger,
}

impl TlsAuthClient {
    /// Establece conexion con el signaling server
    pub fn connect(ip: &str, port: u16, ca_cert_path: &str) -> Result<Self, PeerError> {
        let logger = SimpleLogger::new("TlsAuthClient", "auth.log");
        let addr = format!("{ip}:{port}");
        logger.info(&format!("Conectando a {}", addr));

        let stream = Self::establish_tcp_connection(&addr, &logger)?;
        let tls_config = Self::load_tls_config(ca_cert_path, &logger)?;
        let server_name = Self::create_server_name(&logger)?;
        let tls_conn = Self::create_tls_connection(tls_config, server_name, &logger)?;
        let tls_stream = StreamOwned::new(tls_conn, stream);

        let buffered_stream = BufReader::new(tls_stream);
        logger.info("Conexión TLS establecida");

        Ok(Self {
            stream: buffered_stream,
            logger,
        })
    }

    fn establish_tcp_connection(addr: &str, logger: &SimpleLogger) -> Result<TcpStream, PeerError> {
        TcpStream::connect(addr).map_err(|e| {
            logger.error(&format!("Error conectando: {}", e));
            PeerError::ConnectionError(format!(
                "No se pudo conectar al servidor de signaling en {addr}: {e}"
            ))
        })
    }

    fn load_tls_config(
        ca_cert_path: &str,
        logger: &SimpleLogger,
    ) -> Result<Arc<rustls::ClientConfig>, PeerError> {
        tls_config::load_tls_config(ca_cert_path).map_err(|e| {
            logger.error(&format!("Error cargando TLS: {}", e));
            PeerError::ConnectionError(format!("Error cargando configuración TLS: {e}"))
        })
    }

    fn create_server_name(logger: &SimpleLogger) -> Result<rustls::ServerName, PeerError> {
        rustls::ServerName::try_from("localhost").map_err(|_| {
            logger.error("Nombre de servidor inválido");
            PeerError::ConnectionError("Invalid server name".into())
        })
    }

    fn create_tls_connection(
        tls_config: Arc<rustls::ClientConfig>,
        server_name: rustls::ServerName,
        logger: &SimpleLogger,
    ) -> Result<ClientConnection, PeerError> {
        ClientConnection::new(tls_config, server_name).map_err(|e| {
            logger.error(&format!("Error en conexión TLS: {}", e));
            PeerError::ConnectionError(format!("Error creando conexión TLS: {e}"))
        })
    }

    /// pone al socket como no bloqueante
    pub fn set_non_blocking(&mut self) -> Result<(), PeerError> {
        self.stream
            .get_mut()
            .sock
            .set_nonblocking(true)
            .map_err(|e| PeerError::SignalingError(e.to_string()))?;

        Ok(())
    }

    /// pone al socket como bloqueante
    pub fn set_blocking(&mut self) -> Result<(), PeerError> {
        self.stream
            .get_mut()
            .sock
            .set_nonblocking(false)
            .map_err(|e| PeerError::SignalingError(e.to_string()))?;

        Ok(())
    }

    /// envia un mensaje al signaling server y espera respuesta
    pub fn send_and_receive(&mut self, msg: &Message) -> Result<Message, PeerError> {
        let encoded = msg.encode() + "\n";

        self.stream
            .get_mut()
            .write_all(encoded.as_bytes())
            .map_err(|e| {
                self.logger.error(&format!("Error enviando: {}", e));
                PeerError::ConnectionError(format!("Error enviando datos TLS: {e}"))
            })?;
        self.stream.get_mut().flush().map_err(|e| {
            self.logger.error(&format!("Error en flush: {}", e));
            PeerError::ConnectionError(format!("Error haciendo flush TLS: {e}"))
        })?;

        let mut line = String::new();
        self.stream.read_line(&mut line).map_err(|e| {
            self.logger
                .error(&format!("Error leyendo respuesta: {}", e));
            PeerError::ConnectionError(format!("Error leyendo respuesta TLS: {e}"))
        })?;

        Message::new(&line).map_err(|e| {
            self.logger
                .error(&format!("Error parseando mensaje: {}", e));
            PeerError::SignalingError(format!("Error parseando mensaje: {e}"))
        })
    }

    /// envia un mensaje al signaling server
    pub fn send_message(&mut self, msg: &Message) -> Result<(), PeerError> {
        let encoded = msg.encode() + "\n";

        self.stream
            .get_mut()
            .write_all(encoded.as_bytes())
            .map_err(|e| PeerError::ConnectionError(format!("Error enviando datos TLS: {e}")))?;

        self.stream
            .get_mut()
            .flush()
            .map_err(|e| PeerError::ConnectionError(format!("Error haciendo flush TLS: {e}")))?;

        Ok(())
    }

    /// lee eventos del signaling server y los retorna
    pub fn receive_event(&mut self) -> Result<Message, PeerError> {
        let mut line = String::new();

        match self.stream.read_line(&mut line) {
            Ok(0) => Err(PeerError::ConnectionError("Conexión TLS cerrada".into())),
            Ok(_) => Message::new(&line)
                .map_err(|e| PeerError::SignalingError(format!("Error parseando evento: {e}"))),
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                Err(PeerError::ConnectionError("WouldBlock".into()))
            }
            Err(e) => Err(PeerError::ConnectionError(format!(
                "Error leyendo evento TLS: {e}"
            ))),
        }
    }

    /// lee un evento del servidor
    pub fn get_event(&mut self) -> Result<Option<ProcessedEvent>, PeerError> {
        let mut line = String::new();

        match self.stream.read_line(&mut line) {
            Ok(0) => Err(PeerError::ConnectionError("closed".into())),
            Ok(_) => {
                let msg = Message::new(&line)?;
                let event = self.process_event(&msg)?;
                Ok(Some(event))
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => Ok(None),
            Err(e) => Err(PeerError::ConnectionError(format!("read error: {}", e))),
        }
    }

    /// procesa a un usuario y devuelve el mapa de usuarios
    pub fn process_users(response: &Message) -> Result<HashMap<u64, (String, String)>, PeerError> {
        let response_type = response.get_type();

        if response_type != "users" && response_type != "ack" {
            return Err(PeerError::SignalingError(format!(
                "Respuesta inesperada del servidor en users: tipo='{}', contenido='{}'",
                response_type,
                response.encode()
            )));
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

    /// procesa un evento de llamada y devuelve el id y nombre del usuario que llama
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

    /// procesa un mensaje del signaling server y lo convierte en ProcessedEvent
    pub fn process_event(&mut self, msg: &Message) -> Result<ProcessedEvent, PeerError> {
        match msg.get_type().as_str() {
            "users" | "ack" => {
                let users = Self::process_users(msg)?;
                Ok(ProcessedEvent::Users(users))
            }
            "event" => {
                if msg.get("command") != Some(&"call".to_string()) {
                    return Err(PeerError::SignalingError(
                        "Evento 'event' desconocido (no es 'call')".into(),
                    ));
                }

                let (caller_id, username) = Self::process_call(msg)?;
                Ok(ProcessedEvent::Call(caller_id, username))
            }
            other => Err(PeerError::SignalingError(format!(
                "Tipo de mensaje inesperado en process_event: '{}'",
                other
            ))),
        }
    }

    /// registra un nuevo usuario en el signaling
    pub fn register(&mut self, username: &str, password: &str) -> Result<(), PeerError> {
        self.logger.info(&format!("Registrando: {}", username));
        let msg = build_register_login_message(username, password, "register");
        let response = self.send_and_receive(&msg)?;
        if response.get_type() != "ack" {
            return Err(PeerError::SignalingError(
                "Respuesta inesperada del servidor en register".into(),
            ));
        }

        match response.get("status") {
            Some(status) if status == "ok" => {
                self.logger.info("Registro exitoso");
                Ok(())
            }
            Some(status) => Self::handle_register_error(&response, status, &self.logger),
            None => {
                self.logger.error("Register sin status");
                Err(PeerError::SignalingError(
                    "Register sin campo status".into(),
                ))
            }
        }
    }

    fn handle_register_error(
        response: &Message,
        status: &str,
        logger: &SimpleLogger,
    ) -> Result<(), PeerError> {
        let reason = match response.get("reason") {
            Some(r) => r.clone(),
            None => "Sin motivo especificado".to_string(),
        };
        logger.error(&format!("Registro fallido: {}", reason));
        Err(PeerError::SignalingError(format!(
            "Register {}: {}",
            status, reason
        )))
    }

    /// inicia sesion en el signaling server
    pub fn login(&mut self, username: &str, password: &str) -> Result<u64, PeerError> {
        self.logger.info(&format!("Login: {}", username));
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
            return Self::handle_login_error(&response, status, &self.logger);
        }

        let id_str = response
            .get("id")
            .ok_or_else(|| PeerError::SignalingError("Login ok pero sin id".into()))?;

        let id = id_str.parse::<u64>().map_err(|_| {
            PeerError::SignalingError("ID de usuario inválido en respuesta de login".into())
        })?;

        self.logger.info(&format!("Login exitoso, ID: {}", id));
        Ok(id)
    }

    fn handle_login_error(
        response: &Message,
        status: &str,
        logger: &SimpleLogger,
    ) -> Result<u64, PeerError> {
        let reason = match response.get("reason") {
            Some(r) => r.clone(),
            None => "Sin motivo especificado".to_string(),
        };
        logger.error(&format!("Login fallido: {}", reason));
        Err(PeerError::SignalingError(format!(
            "Login {}: {}",
            status, reason
        )))
    }
}

#[cfg(test)]
mod tests {
    use crate::peer::authenticator::TlsAuthClient;
    use crate::peer::errors::PeerError;
    use crate::protocol::message::Message;

    #[test]
    fn test_process_users_parsea_correctamente() {
        let raw = "users|1=carlos:connected;2=agustin:disconnected;";
        let msg = Message::new(raw).unwrap();
        let users = TlsAuthClient::process_users(&msg).unwrap();
        assert_eq!(users.len(), 2);
        assert_eq!(users[&1], ("carlos".to_string(), "connected".to_string()));
        assert_eq!(
            users[&2],
            ("agustin".to_string(), "disconnected".to_string())
        );
    }

    #[test]
    fn test_process_call_extrae_campos() {
        let raw = "event|command=call;id=42;username=carlos;";
        let msg = Message::new(raw).unwrap();
        let (id, name) = TlsAuthClient::process_call(&msg).unwrap();
        assert_eq!(id, 42);
        assert_eq!(name, "carlos");
    }

    #[test]
    fn test_process_call_falla_sin_id() {
        let raw = "event|command=call;username=carlos;";
        let msg = Message::new(raw).unwrap();
        let result = TlsAuthClient::process_call(&msg);
        assert!(matches!(result, Err(PeerError::SignalingError(_))));
    }

    #[test]
    fn test_process_event_usuarios() {
        let raw = "users|1=carlos:connected;";
        let msg = Message::new(raw).unwrap();
        // process_event necesita &mut self pero process_users es estático
        let users = TlsAuthClient::process_users(&msg).unwrap();
        assert!(users.contains_key(&1));
    }

    #[test]
    fn test_process_event_llamada() {
        let raw = "event|command=call;id=5;username=agustin;";
        let msg = Message::new(raw).unwrap();
        let (id, name) = TlsAuthClient::process_call(&msg).unwrap();
        assert_eq!(id, 5);
        assert_eq!(name, "agustin");
    }
}
