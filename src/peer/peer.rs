use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::peer_state::PeerState;
use crate::peer::signaling::Signaling;
use crate::peer::transport::Transport;
use crate::peer::utils::{complete_ice_connection, create_ice_agent, generate_offer};

use crate::protocol::peer_server::Message;
use crate::protocol::peer_server::{
    encode_message, make_guest_choice_call_message, make_guest_join_call_message,
    make_guest_view_calls_message, make_host_create_call_message,
};

use crate::sdp::ssrc::Ssrc;

use crate::ice::agent::IceAgent;
use crate::ice::ice_transport::IceTransport;

pub struct Peer<T: Transport> {
    identity: Identity,
    state: PeerState,
    signaling: Signaling<T>,
}

impl<T: Transport> Peer<T> {
    /// Crea un nuevo Peer con la identidad dada.
    pub fn new(identity: Identity, signaling: Signaling<T>) -> Self {
        Peer {
            identity,
            state: PeerState::Idle,
            signaling,
        }
    }

    pub fn connect_server(&mut self, transport: T) -> Result<(), PeerError> {
        self.signaling.connect_transport(transport)?;
        Ok(())
    }

    // start_videocall ahora devuelve el IceAgent creado
    pub fn start_videocall(&mut self) -> Result<IceAgent, PeerError> {
        let agent = create_ice_agent(true, 2)?;
        let offer_text = generate_offer(&agent, &mut self.signaling, &self.identity)?;
        self.send_offer(&offer_text)?;
        self.state = PeerState::Connected;
        Ok(agent)
    }

    pub fn receive_answer_and_connect(
        &mut self,
        agent: &mut IceAgent,
    ) -> Result<Vec<IceTransport>, PeerError> {
        self.signaling.receive_sdp()?;
        self.validate_remote_sdp_or_clear()?;
        let transport = complete_ice_connection(agent, &self.signaling)?;
        Ok(transport)
    }

    /// Se une a una llamada existente (como controlled)
    pub fn join_videocall(&mut self, call_id: &str) -> Result<Vec<IceTransport>, PeerError> {
        let mut agent = create_ice_agent(false, 2)?;
        let _offer_text = generate_offer(&agent, &mut self.signaling, &self.identity)?;

        self.validate_remote_sdp_or_clear()?;
        self.signaling.generate_answer()?;

        let answer_text = self.signaling.get_local_sdp_text()?;
        self.send_call_request(|addr| make_guest_join_call_message(call_id, addr, &answer_text))?;
        let transport = complete_ice_connection(&mut agent, &self.signaling)?;

        Ok(transport)
    }

    pub fn view_videocalls(&mut self) -> Result<(), PeerError> {
        self.send_call_request(|addr| make_guest_view_calls_message(addr))
    }

    pub fn choice_videocall(&mut self, call_id: &str) -> Result<(), PeerError> {
        self.send_call_request(|addr| make_guest_choice_call_message(call_id, addr))?;
        let _offer_sdp = self.receive_remote_sdp()?;
        Ok(())
    }

    pub fn hangup(&mut self) {
        // 1. Si existe un IceTransport activo, cerrarlo.
        // 2. Limpiar la llamada activa.
        // 3. Cambiar el estado del peer a Idle.
        // 4. (Opcional) Notificar al signaling server que el peer se ha desconectado.
    }

    pub fn send_offer(&mut self, offer_text: &str) -> Result<(), PeerError> {
        // Obtener dirección del peer
        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;

        // Crear mensaje de tipo host_create_call
        let msg = make_host_create_call_message(addr, offer_text);

        // Codificar el mensaje
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;

        // Enviar por signaling
        self.signaling.send_sdp(encoded.as_bytes())?;

        Ok(())
    }

    pub fn receive_answer(&mut self) -> Result<(), PeerError> {
        self.signaling.receive_sdp()?;
        self.validate_remote_sdp_or_clear()?;
        Ok(())
    }

    pub fn receive_calls(&mut self) -> Result<Vec<String>, PeerError> {
        let calls = self.signaling.receive_calls()?;
        if calls.is_empty() {
            return Err(PeerError::SignalingError(
                "No hay llamadas disponibles".into(),
            ));
        }
        Ok(calls)
    }

    pub fn receive_remote_sdp(&mut self) -> Result<String, PeerError> {
        self.signaling.receive_sdp()?;
        let sdp = self.signaling.get_remote_sdp()?;
        Ok(sdp.to_string())
    }

    pub fn get_ssrc_sender(&self) -> Vec<Ssrc> {
        self.signaling.get_ssrc_sender()
    }

    pub fn get_ssrc_receiver(&self) -> Vec<Ssrc> {
        self.signaling.get_ssrc_receiver()
    }

    fn send_call_request<F>(&mut self, msg_builder: F) -> Result<(), PeerError>
    where
        F: FnOnce(&str) -> Message,
    {
        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;
        let msg = msg_builder(addr);
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;
        self.signaling.send_sdp(encoded.as_bytes())?;
        Ok(())
    }

    fn validate_remote_sdp_or_clear(&mut self) -> Result<(), PeerError> {
        if self.signaling.has_remote_sdp() {
            if let Err(e) = self.signaling.validate_remote_sdp() {
                self.signaling.clear_remote_sdp();
                return Err(e);
            }
        }
        Ok(())
    }

}
