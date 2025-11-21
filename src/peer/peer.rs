use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::peer_state::PeerState;
use crate::peer::authenticator::AuthClient;
use crate::peer::utils::{complete_ice_connection_with_sdp, create_ice_agent, generate_offer_with_identity};
use crate::sdp::ssrc::Ssrc;
use crate::sdp::SessionDescription;
use crate::ice::agent::IceAgent;
use crate::ice::ice_transport::IceTransport;
use crate::protocol::message::Message;
use crate::protocol::senders::{build_call_message, build_reply_message, build_answer_message, build_bye_message, build_users_message};
use std::collections::HashMap;

/// Peer que maneja videollamadas P2P con autenticación
pub struct Peer {
    identity: Identity,
    state: PeerState,
    auth_client: AuthClient,
    user_id: Option<u64>,
    local_sdp: Option<SessionDescription>,
    remote_sdp: Option<SessionDescription>,
    current_target: Option<u64>,
}

impl Peer {
    /// Crea un nuevo Peer conectándose al servidor
    pub fn connect(server_ip: &str, server_port: u16, username: &str) -> Result<Self, PeerError> {
        let auth_client = AuthClient::connect(server_ip, server_port)?;
        let identity = Identity::new(username, username, None, None);
        
        Ok(Peer {
            identity,
            state: PeerState::Idle,
            auth_client,
            user_id: None,
            local_sdp: None,
            remote_sdp: None,
            current_target: None,
        })
    }

    /// Registra un nuevo usuario
    pub fn register(&mut self, username: &str, password: &str) -> Result<(), PeerError> {
        self.auth_client.register(username, password)
    }

    /// Inicia sesión
    pub fn login(&mut self, username: &str, password: &str) -> Result<u64, PeerError> {
        let user_id = self.auth_client.login(username, password)?;
        self.user_id = Some(user_id);
        Ok(user_id)
    }

    /// Obtiene la lista de usuarios conectados
    pub fn get_users(&mut self) -> Result<HashMap<u64, (String, String)>, PeerError> {
        let user_id = self.user_id.ok_or_else(|| 
            PeerError::SignalingError("No hay sesión iniciada".into())
        )?;

        let msg = build_users_message(user_id);
        let response = self.send_and_receive(&msg)?;

        let response_type = response.get_type();
        if response_type != "users" && response_type != "ack" {
            return Err(PeerError::SignalingError(
                format!("Respuesta inesperada del servidor en users: tipo='{}', contenido='{}'",
                        response_type, response.encode())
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

    /// Inicia una videollamada como controlling peer (firma similar a la anterior)
    pub fn start_videocall(&mut self, target_id: u64) -> Result<IceAgent, PeerError> {
        let user_id = self.user_id.ok_or_else(|| 
            PeerError::SignalingError("No hay sesión iniciada".into())
        )?;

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
            return Err(PeerError::SignalingError(
                format!("Respuesta inesperada: {:?}", response.get_type())
            ));
        }
        
        self.state = PeerState::Connected;
        Ok(agent)
    }

    /// Espera y recibe el reply (SDP offer) del peer remoto
    pub fn receive_answer_and_connect(
        &mut self,
        agent: &mut IceAgent,
    ) -> Result<Vec<IceTransport>, PeerError> {
        let user_id = self.user_id.ok_or_else(|| 
        PeerError::SignalingError("No hay sesión iniciada".into())
        )?;

        let target_id = self.current_target.ok_or_else(|| 
            PeerError::SignalingError("No hay target_id guardado".into())
        )?;

        // Esperar evento "reply" con el SDP offer del target
        let event = self.receive_event()?;
        
        if event.get_type() != "event" {
            return Err(PeerError::SignalingError(
                format!("Esperaba evento, recibido: {}", event.get_type())
            ));
        }

        let command = event.get("command")
            .ok_or_else(|| PeerError::SignalingError("Evento sin comando".into()))?;

        if command != "reply" {
            return Err(PeerError::SignalingError(
                format!("Esperaba reply, recibido: {}", command)
            ));
        }

        let sdp_text = event.get("sdp")
            .ok_or_else(|| PeerError::SignalingError("Reply sin SDP".into()))?;
        let sdp_unescaped = sdp_text.replace("\\n", "\r\n");
        let remote_sdp = SessionDescription::parsear_cadena(&sdp_unescaped)?;
        
        // Generar answer (pasamos &remote_sdp, no self.remote_sdp)
        let local_sdp_ref = self.local_sdp.as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP local".into()))?;
        
        let answer = local_sdp_ref.generate_answer(&remote_sdp)?;
        
        // Guardar SDPs (move, no clone)
        self.remote_sdp = Some(remote_sdp);
        self.local_sdp = Some(answer);

        // Enviar answer al servidor
        let answer_text = self.local_sdp.as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP local para enviar answer".into()))?
            .to_string();

        // ====== DEBUG: PRINT 1 ======
        println!("\n🔵 ALICE: SDP ANSWER ORIGINAL (antes de escapar):");
        println!("Longitud: {} bytes", answer_text.len());
        println!("Primeras 200 chars: {:?}", &answer_text[..answer_text.len().min(200)]);
        println!("Contiene \\r\\n? {}", answer_text.contains("\r\n"));
        println!("Contiene candidates? {}", answer_text.contains("a=candidate"));
        // ============================

        // Escapar saltos de línea (el SDP usa \r\n como par)
        // Primero reemplazamos \r\n, luego cualquier \n suelto
        let escaped_sdp = answer_text
            .replace("\r\n", "\\n")
            .replace('\n', "\\n");

        // ====== DEBUG: PRINT 2 ======
        println!("\n🔵 ALICE: SDP ANSWER ESCAPADO:");
        println!("Longitud: {} bytes", escaped_sdp.len());
        println!("Primeras 200 chars: {:?}", &escaped_sdp[..escaped_sdp.len().min(200)]);
        println!("Contiene \\n real (byte 10)? {}", escaped_sdp.as_bytes().contains(&10));
        println!("Contiene \\\\n (escapado)? {}", escaped_sdp.contains("\\n"));
        // ============================

        let msg = build_answer_message(user_id, target_id, &escaped_sdp);
        self.send_message(&msg)?;

        // Consumir el ACK del servidor
        let ack = self.receive_event()?;
        if ack.get_type() == "ack" {
            if ack.get("status") != Some(&"ok".to_string()) {
                return Err(PeerError::SignalingError(
                    format!("Servidor rechazó answer: {:?}", ack.get("reason"))
                ));
            }
            // ACK exitoso, continuar
        } else {
            return Err(PeerError::SignalingError(
                format!("Esperaba ack después de answer, recibido: {}", ack.get_type())
            ));
        }

        // Completar conexión ICE
        let remote_sdp_ref = self.remote_sdp.as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP remoto para ICE".into()))?;
        let transports = complete_ice_connection_with_sdp(agent, remote_sdp_ref)?;
        
        Ok(transports)
    }

    /// Se une a una llamada existente (como controlled peer)
    /// Mantiene firma similar para compatibilidad
    pub fn join_videocall(&mut self, caller_id: u64) -> Result<Vec<IceTransport>, PeerError> {
        let user_id = self.user_id.ok_or_else(|| 
            PeerError::SignalingError("No hay sesión iniciada".into())
        )?;

        // 1. Crear agente ICE como controlled
        let mut agent = create_ice_agent(false, 2)?;
        
        // 2. Generar nuestro offer (que será el reply)
        let offer = generate_offer_with_identity(&agent, &self.identity)?;
        let offer_text = offer.to_string();
        self.local_sdp = Some(offer);
        
        // 3. Enviar reply con nuestro SDP
        let escaped_sdp = offer_text.replace("\r\n", "\\n");
        let msg = build_reply_message(caller_id, user_id, &escaped_sdp);
        self.send_message(&msg)?;

        let ack = self.receive_event()?;
        if ack.get_type() == "ack" {
            // Verificar que fue exitoso
            if ack.get("status") != Some(&"ok".to_string()) {
                return Err(PeerError::SignalingError(
                    format!("Servidor rechazó reply: {:?}", ack.get("reason"))
                ));
            }
            // ACK exitoso, continuar
        } else {
            // Si no es ACK, es raro pero continuamos (tal vez es el evento que esperamos)
            return Err(PeerError::SignalingError(
                format!("Esperaba ack después de reply, recibido: {}", ack.get_type())
            ));
        }
        
        // 4. Esperar answer del caller
        let event = self.receive_event()?;
        
        if event.get_type() != "event" {
            return Err(PeerError::SignalingError(
                format!("Esperaba evento, recibido: {}", event.get_type())
            ));
        }

        let command = event.get("command")
            .ok_or_else(|| PeerError::SignalingError("Evento sin comando".into()))?;

        if command != "answer" {
            return Err(PeerError::SignalingError(
                format!("Esperaba answer, recibido: {}", command)
            ));
        }

        let sdp_text = event.get("sdp")
            .ok_or_else(|| PeerError::SignalingError("Answer sin SDP".into()))?;

        // ====== DEBUG: PRINT 3 ======
        println!("\n🟢 BOB: SDP ANSWER RECIBIDO (escapado):");
        println!("Longitud: {} bytes", sdp_text.len());
        println!("Primeras 200 chars: {:?}", &sdp_text[..sdp_text.len().min(200)]);
        println!("Contiene \\\\n (escapado)? {}", sdp_text.contains("\\n"));
        println!("Contiene \\n real (byte 10)? {}", sdp_text.as_bytes().contains(&10));
        // ============================

        // Desescapar saltos de línea (el SDP usa \r\n)
        let sdp_unescaped = sdp_text.replace("\\n", "\r\n");

        // ====== DEBUG: PRINT 4 ======
        println!("\n🟢 BOB: SDP ANSWER DESESCAPADO:");
        println!("Longitud: {} bytes", sdp_unescaped.len());
        println!("Primeras 200 chars: {:?}", &sdp_unescaped[..sdp_unescaped.len().min(200)]);
        println!("Contiene \\r\\n? {}", sdp_unescaped.contains("\r\n"));
        println!("Contiene candidates? {}", sdp_unescaped.contains("a=candidate"));
        // ============================

        let remote_sdp = SessionDescription::parsear_cadena(&sdp_unescaped)?;

        // ====== DEBUG: PRINT 5 ======
        println!("\n🟢 BOB: SDP PARSEADO:");
        println!("Número de media descriptions: {}", remote_sdp.media_descriptions().len());
        for (i, media) in remote_sdp.media_descriptions().iter().enumerate() {
            println!("  Media {}: {} candidates", i, 
                media.atributos().iter().filter(|a| a.candidate().is_some()).count());
        }
        // ============================

        // Completar conexión ICE
        let remote_sdp_ref = self.remote_sdp.as_ref()
            .ok_or_else(|| PeerError::SignalingError("No hay SDP remoto para ICE".into()))?;
        let transports = complete_ice_connection_with_sdp(&mut agent, remote_sdp_ref)?;
        
        Ok(transports)
    }

    /// Espera una llamada entrante
    pub fn wait_for_incoming_call(&mut self) -> Result<(u64, String), PeerError> {
        loop {
            let event = self.receive_event()?;
            
            if event.get_type() != "event" {
                continue;
            }

            let command = event.get("command");
            if command != Some(&"call".to_string()) {
                continue;
            }

            let caller_id = event.get("id")
                .ok_or_else(|| PeerError::SignalingError("Call sin id".into()))?
                .parse::<u64>()
                .map_err(|_| PeerError::SignalingError("ID inválido".into()))?;

            let username = event.get("username")
                .ok_or_else(|| PeerError::SignalingError("Call sin username".into()))?
                .clone();

            return Ok((caller_id, username));
        }
    }

    /// Finaliza la llamada
    pub fn hangup(&mut self) -> Result<(), PeerError> {
        if let Some(user_id) = self.user_id {
            let msg = build_bye_message(user_id);
            let _response = self.send_and_receive(&msg)?;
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