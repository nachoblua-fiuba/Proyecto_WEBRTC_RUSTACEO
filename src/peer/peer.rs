use crate::ice_stun::agent::IceAgent;
use crate::ice_stun::ice_transport::IceTransport;
use crate::logger::logger::SimpleLogger;
use crate::peer::authenticator::ProcessedEvent;
use crate::peer::authenticator::TlsAuthClient;
use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::peer_state::PeerState;
use crate::peer::utils::{
    complete_ice_connection_with_sdp, create_ice_agent, generate_offer_with_identity,
};
use crate::protocol::message::Message;
use crate::protocol::senders::{
    build_answer_message, build_bye_message, build_call_message, build_reply_message,
    build_users_message, build_timeout_message,
};
use crate::sdp::SessionDescription;
use crate::sdp::ssrc::Ssrc;
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub struct Peer {
    identity: Identity,
    state: PeerState,
    auth_client: TlsAuthClient,
    user_id: Option<u64>,
    local_sdp: Option<SessionDescription>,
    remote_sdp: Option<SessionDescription>,
    current_target: Option<u64>,
    logger: SimpleLogger,
}

impl Peer {
    pub fn connect(server_ip: &str, server_port: u16, username: &str) -> Result<Self, PeerError> {
        let logger = SimpleLogger::new("Peer", "peer.log");
        logger.info(&format!("Conectando a {}:{}", server_ip, server_port));

        let auth_client =
            TlsAuthClient::connect(server_ip, server_port, "src/certificates/root-ca.pem")?;
        let identity = Identity::new(username, username, None, None);

        logger.info(&format!("Conexión establecida para {}", username));
        Ok(Peer {
            identity,
            state: PeerState::Idle,
            auth_client,
            user_id: None,
            local_sdp: None,
            remote_sdp: None,
            current_target: None,
            logger,
        })
    }

    /// Registra un nuevo usuario
    pub fn register(&mut self, username: &str, password: &str) -> Result<(), PeerError> {
        self.logger
            .info(&format!("Registrando usuario: {}", username));
        self.auth_client
            .register(username, password)
            .map(|_| {
                self.logger.info("Registro exitoso");
            })
            .map_err(|e| {
                self.logger.error(&format!("Error en registro: {}", e));
                e
            })
    }

    /// Inicia sesión
    pub fn login(&mut self, username: &str, password: &str) -> Result<u64, PeerError> {
        self.logger.info(&format!("Login: {}", username));
        let user_id = self.auth_client.login(username, password)?;
        self.user_id = Some(user_id);
        self.logger.info(&format!("Login exitoso, ID: {}", user_id));
        Ok(user_id)
    }

    /// Obtiene la lista de usuarios conectados
    pub fn get_users(&mut self) -> Result<(), PeerError> {
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;

        let msg = build_users_message(user_id);
        self.send_message(&msg)?;
        Ok(())
    }

    pub fn is_user_connected(&mut self, target_id: u64) -> Result<bool, PeerError> {
        let users = self.get_event()?;
        
        match users.get(&target_id) {
            Some((_, status)) => Ok(status == "connected"),
            None => Ok(false),
        }
    }

    pub fn get_event(&mut self) -> Result<HashMap<u64, (String, String)>, PeerError> {
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;

        let msg = build_users_message(user_id);
        let response = self.send_and_receive(&msg)?;

        let response_type = response.get_type();
        if response_type != "users" && response_type != "ack" {
            self.logger
                .error(&format!("Respuesta inesperada: {}", response_type));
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

        self.logger
            .debug(&format!("{} usuarios conectados", users.len()));
        Ok(users)
    }

    pub fn get_event_user_call(&mut self) -> Result<Option<ProcessedEvent>, PeerError> {
        self.auth_client.get_event()
    }

    /// Inicia una videollamada como controlling peer
    pub fn start_videocall(&mut self, target_id: u64) -> Result<IceAgent, PeerError> {
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;

        self.logger.info(&format!("Llamando a {}", target_id));
        self.current_target = Some(target_id);

        // 1. Crear agente ICE
        let agent = create_ice_agent(true, 2)?;

        // 2. Generar offer SDP
        let offer = generate_offer_with_identity(&agent, &self.identity)?;
        self.local_sdp = Some(offer);

        // 3. Enviar call al servidor
        let msg = build_call_message(user_id, target_id);
        let response = self.send_and_receive(&msg)?;

        if response.get_type() != "call_ack" && response.get_type() != "ack" {
            self.logger
                .error(&format!("Respuesta inesperada: {:?}", response.get_type()));
            return Err(PeerError::SignalingError(format!(
                "Respuesta inesperada: {:?}",
                response.get_type()
            )));
        }

        self.logger.debug("Call enviado");
        self.state = PeerState::Connected;
        Ok(agent)
    }

    /// Espera y recibe el reply (SDP offer) del peer remoto
    pub fn receive_answer_and_connect(
        &mut self,
        agent: &mut IceAgent,
    ) -> Result<Option<Vec<IceTransport>>, PeerError> {
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;

        let target_id = self
            .current_target
            .ok_or_else(|| PeerError::SignalingError("No hay target_id guardado".into()))?;
        self.logger.debug("Esperando reply");

        // Esperar evento "reply" con el SDP offer del target
        // ✅ NUEVO: Configurar timeout de 30 segundos
        let timeout = Duration::from_secs(25);
        let start_time = Instant::now();

        // ✅ NUEVO: Poner el socket en modo no bloqueante
        self.auth_client.set_non_blocking()?;

        // Esperar evento "reply" con el SDP offer del target
        let event = loop {
            // ✅ Verificar si se excedió el timeout
            if start_time.elapsed() > timeout {
                println!("Time out esperando respuesta");
                self.auth_client.set_blocking()?;
                let _ = self.send_timeout(target_id);
                return Ok(None);
            }

            // ✅ Intentar recibir evento sin bloquear
            match self.try_receive_event() {
                Ok(Some(msg)) => {
                    // Verificar si es el evento reply que esperamos
                    if msg.get_type() == "event" && msg.get("command") == Some(&"reply".to_string())
                    {
                        break msg;
                    }
                    // Si no es reply, ignorar y seguir esperando
                    println!(
                        "[PEER] Ignorando mensaje mientras espero reply: {:?}",
                        msg.get_type()
                    );
                    continue;
                }
                Ok(None) => {
                    continue;
                }
                Err(e) => {
                    self.auth_client.set_blocking()?;
                    return Err(e);
                }
            }
        };

        self.auth_client.set_blocking()?;

        if event.get_type() != "event" {
            return Err(PeerError::SignalingError(format!(
                "Esperaba evento, recibido: {}",
                event.get_type()
            )));
        }

        let command = event
            .get("command")
            .ok_or_else(|| PeerError::SignalingError("Evento sin comando".into()))?;

        if command != "reply" {
            return Err(PeerError::SignalingError(format!(
                "Esperaba reply, recibido: {}",
                command
            )));
        }

        let sdp_text = event
            .get("sdp")
            .ok_or_else(|| PeerError::SignalingError("Reply sin SDP".into()))?;
        if sdp_text.is_empty() {
            self.logger.warn("Llamada rechazada");
            return Ok(None);
        }
        let sdp_unescaped = sdp_text.replace("\\n", "\n");
        let remote_sdp = SessionDescription::parsear_cadena(&sdp_unescaped)?;

        // Generar answer (pasamos &remote_sdp, no self.remote_sdp)
        let local_sdp_ref = self
            .local_sdp
            .as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP local".into()))?;

        let answer = local_sdp_ref.generate_answer(&remote_sdp)?;

        // Guardar SDPs (move, no clone)
        self.remote_sdp = Some(remote_sdp);
        self.local_sdp = Some(answer);

        // Enviar answer al servidor
        let answer_text = self
            .local_sdp
            .as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP local para enviar answer".into()))?
            .to_str();
        let escaped_sdp = answer_text.replace('\n', "\\n");
        let msg = build_answer_message(user_id, target_id, &escaped_sdp);
        self.send_message(&msg)?;

        self.logger.debug("Answer enviado");

        // Consumir el ACK del servidor
        let ack = self.receive_event()?;
        if ack.get_type() == "ack" {
            if ack.get("status") != Some(&"ok".to_string()) {
                self.logger.error("Answer rechazado");
                return Err(PeerError::SignalingError(format!(
                    "Servidor rechazó answer: {:?}",
                    ack.get("reason")
                )));
            }
            // ACK exitoso, continuar
        } else {
            return Err(PeerError::SignalingError(format!(
                "Esperaba ack después de answer, recibido: {}",
                ack.get_type()
            )));
        }

        // Completar conexión ICE
        let remote_sdp_ref = self
            .remote_sdp
            .as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP remoto para ICE".into()))?;
        let transports = complete_ice_connection_with_sdp(agent, remote_sdp_ref)?;

        self.logger.info("Llamada establecida");
        Ok(Some(transports))
    }

    fn try_receive_event(&mut self) -> Result<Option<Message>, PeerError> {
        // Como ya pusimos el socket en modo no bloqueante, receive_event
        // retornará WouldBlock si no hay datos
        match self.auth_client.receive_event() {
            Ok(msg) => Ok(Some(msg)),
            Err(PeerError::ConnectionError(ref msg)) if msg.contains("WouldBlock") => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Se une a una llamada existente (como controlled peer)
    pub fn join_videocall(&mut self, caller_id: u64) -> Result<Vec<IceTransport>, PeerError> {
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;

        self.logger
            .info(&format!("Aceptando llamada de {}", caller_id));

        // 1. Crear agente ICE como controlled
        let mut agent = create_ice_agent(false, 2)?;

        // 2. Generar nuestro offer (que será el reply)
        let offer = generate_offer_with_identity(&agent, &self.identity)?;
        let offer_text = offer.to_str();
        self.local_sdp = Some(offer);

        // 3. Enviar reply con nuestro SDP
        let escaped_sdp = offer_text.replace('\n', "\\n");
        let msg = build_reply_message(caller_id, user_id, &escaped_sdp);
        self.send_message(&msg)?;

        self.logger.debug("Reply enviado");

        // 4. ✅ BUSCAR el ACK de reply (ignorar otros)
        loop {
            let ack = self.receive_event()?;
            println!("[JOIN] Recibido: {}", ack);

            if ack.get_type() == "ack" {
                let command = ack.get("command");

                // Si es el ACK de reply, procesar
                if command == Some(&"reply".to_string()) {
                    if ack.get("status") != Some(&"ok".to_string()) {
                        self.logger.error("Reply rechazado");
                        return Err(PeerError::SignalingError(format!(
                            "Servidor rechazó reply: {:?}",
                            ack.get("reason")
                        )));
                    }
                    println!("[JOIN] ✅ ACK de reply recibido");
                    break; // Salir del loop
                } else {
                    // Es otro ACK (ej: users), ignorar
                    println!("[JOIN] ⏭️  Ignorando ACK de {:?}", command);
                    continue;
                }
            } else {
                // No es ACK, error
                return Err(PeerError::SignalingError(format!(
                    "Esperaba ack, recibido: {}",
                    ack.get_type()
                )));
            }
        }

        // 5. ✅ BUSCAR el evento answer (ignorar otros)
        self.logger.debug("Esperando answer");
        loop {
            let event = self.receive_event()?;
            println!("[JOIN] Recibido evento: {}", event);

            if event.get_type() != "event" {
                println!("[JOIN] ⏭️  No es evento, ignorando: {}", event.get_type());
                continue;
            }

            let command = event
                .get("command")
                .ok_or_else(|| PeerError::SignalingError("Evento sin comando".into()))?;

            if command == "answer" {
                println!("[JOIN] ✅ Answer recibido");

                let sdp_text = event
                    .get("sdp")
                    .ok_or_else(|| PeerError::SignalingError("Answer sin SDP".into()))?;
                let sdp_unescaped = sdp_text.replace("\\n", "\n");
                let remote_sdp = SessionDescription::parsear_cadena(&sdp_unescaped)?;

                self.remote_sdp = Some(remote_sdp);
                break; // Salir del loop
            } else {
                // Es otro evento (ej: users, call), ignorar
                println!("[JOIN] ⏭️  Ignorando evento: {}", command);
                continue;
            }
        }

        // 6. Completar conexión ICE
        let remote_sdp_ref = self
            .remote_sdp
            .as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP remoto para ICE".into()))?;
        let transports = complete_ice_connection_with_sdp(&mut agent, remote_sdp_ref)?;

        self.logger.info("Llamada establecida");
        Ok(transports)
    }

    pub fn send_timeout(&mut self, caller_id: u64) -> Result<(), PeerError> {
        self.logger
            .info(&format!("Tiempo de espera finalizado"));
        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;
        let msg = build_timeout_message(user_id, caller_id);
        let _response = self.send_and_receive(&msg)?;
        Ok(())
    }

    pub fn reject_call(&mut self, caller_id: u64) -> Result<(), PeerError> {
        self.logger
            .info(&format!("Rechazando llamada de {}", caller_id));

        let user_id = self
            .user_id
            .ok_or_else(|| PeerError::SignalingError("No hay sesión iniciada".into()))?;
        let msg = build_reply_message(caller_id, user_id, "");
        self.send_message(&msg)?;

        loop {
            let ack = self.receive_event()?;
            println!("[JOIN] Recibido: {}", ack);

            if ack.get_type() == "ack" {
                let command = ack.get("command");

                // Si es el ACK de reply, procesar
                if command == Some(&"reply".to_string()) {
                    if ack.get("status") != Some(&"ok".to_string()) {
                        return Err(PeerError::SignalingError(format!(
                            "Servidor rechazó reply: {:?}",
                            ack.get("reason")
                        )));
                    }
                    println!("[JOIN] ✅ ACK de reply recibido");
                    break; // Salir del loop
                } else {
                    // Es otro ACK (ej: users), ignorar
                    println!("[JOIN] ⏭️  Ignorando ACK de {:?}", command);
                    continue;
                }
            } else {
                // No es ACK, error
                return Err(PeerError::SignalingError(format!(
                    "Esperaba ack, recibido: {}",
                    ack.get_type()
                )));
            }
        }
        Ok(())
    }

    /// Espera una llamada entrante
    pub fn wait_for_incoming_call(&mut self) -> Result<(u64, String), PeerError> {
        self.logger.debug("Esperando llamada entrante");
        loop {
            let event = self.receive_event()?;
            if event.get_type() != "event" {
                continue;
            }

            let command = event.get("command");
            if command != Some(&"call".to_string()) {
                continue;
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

            self.logger
                .info(&format!("Llamada entrante de {}", username));
            return Ok((caller_id, username));
        }
    }

    /// Finaliza la llamada
    pub fn hangup(&mut self) -> Result<(), PeerError> {
        self.logger.info("Finalizando llamada");
        println!("Entro hangup");
        if let Some(user_id) = self.user_id {
            println!("Entro if");
            let msg = build_bye_message(user_id);
            println!("Paso build");
            let _response = self.send_and_receive(&msg)?;
            println!("Paso SyR");
        }

        self.local_sdp = None;
        self.remote_sdp = None;
        self.current_target = None;
        self.state = PeerState::Idle;
        Ok(())
    }

    /// Obtiene SSRCs del sender
    pub fn get_ssrc_sender(&self) -> Vec<Ssrc> {
        self.local_sdp
            .as_ref()
            .map(|sdp| sdp.get_ssrcs())
            .unwrap_or_default()
    }

    /// Obtiene SSRCs del receiver
    pub fn get_ssrc_receiver(&self) -> Vec<Ssrc> {
        self.remote_sdp
            .as_ref()
            .map(|sdp| sdp.get_ssrcs())
            .unwrap_or_default()
    }

    // Métodos auxiliares privados

    fn send_and_receive(&mut self, msg: &Message) -> Result<Message, PeerError> {
        self.auth_client.send_and_receive(msg)
    }

    fn send_message(&mut self, msg: &Message) -> Result<(), PeerError> {
        self.auth_client.send_message(msg)
    }

    fn receive_event(&mut self) -> Result<Message, PeerError> {
        self.auth_client.receive_event()
    }
}
