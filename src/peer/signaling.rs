use crate::peer::errors::PeerError;
use crate::peer::transport::Transport;
use crate::protocol::peer_server::{ACTION_LIST_CALLS, decode_message};
use crate::sdp::errors::ErrorSDP;
use crate::sdp::ssrc::Ssrc;
use crate::sdp::{MediaDescription, SessionDescription};
use crate::logger::logger::SimpleLogger;

/// Signaling parametrizado por el tipo de transporte T
pub struct Signaling<T: Transport> {
    sdp_local: Option<SessionDescription>,
    sdp_remote: Option<SessionDescription>,
    transport: Option<T>,
    logger: SimpleLogger,
}

impl<T: Transport> Signaling<T> {
    pub fn new() -> Self {
        let logger = SimpleLogger::new("Signaling", "signaling.log");
        Signaling {
            sdp_local: None,
            sdp_remote: None,
            transport: None,
            logger,
        }
    }

    pub fn connect_transport(&mut self, transport: T) -> Result<(), PeerError> {
        self.transport = Some(transport);
        Ok(())
    }

    pub fn get_local_sdp_text(&self) -> Result<String, PeerError> {
        self.sdp_local
            .as_ref()
            .map(|sdp| sdp.to_string())
            .ok_or(PeerError::ConnectionError("No local SDP available".into()))
    }

    pub fn generate_offer(
        &mut self,
        session_id: &str,
        version: u32,
        medias: Vec<MediaDescription>,
    ) -> Result<(), PeerError> {
        let offer: SessionDescription =
            SessionDescription::nueva_oferta(session_id, version, medias);
        self.sdp_local = Some(offer);
        self.logger.info("Offer generado");
        Ok(())
    }

    pub fn set_local_sdp(&mut self, sdp: SessionDescription) {
        self.sdp_local = Some(sdp);
    }

    pub fn validate_remote_sdp(&self) -> Result<(), PeerError> {
        if let (Some(local), Some(remote)) = (&self.sdp_local, &self.sdp_remote) {
            local.validate(remote)?;
            Ok(())
        } else {
            self.logger.error("Faltan SDPs para validar");
            Err(PeerError::SignalingError(
                "No se pudo validar la conexión".into(),
            ))
        }
    }

    pub fn generate_answer(&mut self) -> Result<(), PeerError> {
        if let Some(remote) = &self.sdp_remote {
            let sdp_local = self
                .sdp_local
                .as_ref()
                .ok_or_else(|| {
                    self.logger.error("No hay SDP local para answer");
                    PeerError::SignalingError("No hay SDP local".into())
                })?;
            let answer = sdp_local.generate_answer(remote)?;
            self.sdp_local = Some(answer);
            self.logger.info("Answer generado");
            Ok(())
        } else {
            self.logger.error("No hay SDP remoto para answer");
            Err(PeerError::SignalingError(
                "No se pudo generar la respuesta SDP".into(),
            ))
        }
    }

    pub fn send_sdp(&mut self, data: &[u8]) -> Result<(), PeerError> {
        let transport = self.get_transport()?;
        transport.send(data)
    }

    pub fn receive_sdp(&mut self) -> Result<(), PeerError> {
        let transport = self.get_transport()?;
        let bytes = transport.receive()?;
        let raw_text = String::from_utf8(bytes).map_err(|_| {
            self.logger.error("Error parseando UTF-8");
            PeerError::SdpError(ErrorSDP::FormatoInvalido("No se pudo parsear UTF-8".into()))
        })?;
        let msg = decode_message(&raw_text).map_err(|_| {
            self.logger.error("Mensaje mal formado");
            PeerError::SdpError(ErrorSDP::FormatoInvalido("Mensaje mal formado".into()))
        })?;
        let sdp_text = msg.payload.trim_end_matches(['|', '\n']);
        self.sdp_remote = Some(SessionDescription::parsear_cadena(sdp_text)?);
        self.logger.info("SDP recibido");
        Ok(())
    }

    /// Recibe la lista de videollamadas desde el servidor
    pub fn receive_calls(&mut self) -> Result<Vec<String>, PeerError> {
        let transport: &mut T = self
            .transport
            .as_mut()
            .ok_or(PeerError::TransportNotConnected)?;
        let bytes = transport.receive()?;
        let text = String::from_utf8(bytes).map_err(|_| {
            PeerError::SdpError(ErrorSDP::FormatoInvalido("No se pudo parsear UTF-8".into()))
        })?;

        let msg = decode_message(&text)
            .map_err(|_| PeerError::SignalingError("Error al decodificar mensaje".into()))?;

        if msg.action != ACTION_LIST_CALLS {
            return Err(PeerError::SignalingError(
                "Mensaje recibido no es lista de llamadas".into(),
            ));
        }

        let calls = msg
            .payload
            .split(',')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();

        Ok(calls)
    }

    pub fn get_ssrc_sender(&self) -> Vec<Ssrc> {
        match &self.sdp_local {
            Some(sdp) => sdp.get_ssrcs(),
            None => Vec::new(),
        }
    }

    pub fn get_ssrc_receiver(&self) -> Vec<Ssrc> {
        match &self.sdp_remote {
            Some(sdp) => sdp.get_ssrcs(),
            None => Vec::new(),
        }
    }

    pub fn set_remote_sdp(&mut self, sdp: SessionDescription) {
        self.sdp_remote = Some(sdp);
    }

    pub fn take_remote_sdp(&mut self) -> Option<SessionDescription> {
        self.sdp_remote.take()
    }

    pub fn clear_remote_sdp(&mut self) {
        self.sdp_remote = None;
    }

    pub fn has_remote_sdp(&self) -> bool {
        self.sdp_remote.is_some()
    }

    fn get_transport(&mut self) -> Result<&mut T, PeerError> {
        self.transport
            .as_mut()
            .ok_or(PeerError::TransportNotConnected)
    }

    pub fn get_remote_sdp(&self) -> Result<&SessionDescription, PeerError> {
        self.sdp_remote
            .as_ref()
            .ok_or(PeerError::SignalingError("SDP remoto inválido".into()))
    }
}