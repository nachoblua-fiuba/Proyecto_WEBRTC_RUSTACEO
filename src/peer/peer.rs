use crate::peer::connection_p2p::ConnectionP2P;
use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::peer_state::PeerState;
use crate::peer::signaling::Signaling;
use crate::peer::transport::Transport;
use crate::protocol::peer_server::{
    encode_message, make_guest_choice_call_message, make_guest_join_call_message,
    make_guest_view_calls_message, make_host_create_call_message,
};
use crate::sdp::MediaDescription;

/// Representa un Peer completo con todas sus subestructuras y estado.
pub struct Peer<T: Transport> {
    identity: Identity,
    state: PeerState,
    signaling: Signaling<T>,
    #[allow(dead_code)]
    connection: ConnectionP2P,
}

impl<T: Transport> Peer<T> {
    /// Crea un nuevo Peer con la identidad dada.
    pub fn new(identity: Identity, signaling: Signaling<T>) -> Self {
        Peer {
            identity,
            state: PeerState::Idle,
            signaling,
            connection: ConnectionP2P::new(),
        }
    }

    pub fn connect_server(&mut self, transport: T) -> Result<(), PeerError> {
        self.signaling.connect_transport(transport)?;
        Ok(())
    }

    pub fn start_videocall(
        &mut self,
        session_id: &str,
        medias: Vec<MediaDescription>,
    ) -> Result<(), PeerError> {
        self.signaling.generate_offer(session_id, 1, medias)?;
        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;
        let offer_text = self.signaling.get_local_sdp_text()?;

        let msg = make_host_create_call_message(addr, &offer_text);
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;
        self.signaling.send_sdp(encoded.as_bytes())?;
        self.state = PeerState::Connected;
        Ok(())
    }

    pub fn join_videocall(&mut self, call_id: &str) -> Result<(), PeerError> {
        self.validate_remote_sdp_or_clear()?;

        self.signaling.generate_answer()?;
        let answer_text = self.signaling.get_local_sdp_text()?;

        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;
        let msg = make_guest_join_call_message(call_id, addr, &answer_text);
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;

        self.signaling.send_sdp(encoded.as_bytes())?;
        self.state = PeerState::Connected;

        Ok(())
    }

    pub fn view_videocalls(&mut self) -> Result<(), PeerError> {
        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;
        let msg = make_guest_view_calls_message(addr);
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;
        self.signaling.send_sdp(encoded.as_bytes())?;
        Ok(())
    }

    pub fn choice_videocall(&mut self, call_id: &str) -> Result<(), PeerError> {
        let addr = self.identity.get_addr().ok_or(PeerError::ConnectionError(
            "No se tiene dirección del peer".to_string(),
        ))?;
        let msg = make_guest_choice_call_message(call_id, addr);
        let encoded =
            encode_message(&msg).map_err(|e| PeerError::SignalingError(format!("{:?}", e)))?;
        self.signaling.send_sdp(encoded.as_bytes())?;
        Ok(())
    }

    pub fn receive_answer(&mut self) -> Result<(), PeerError> {
        self.signaling.receive_sdp()?;
        self.validate_remote_sdp_or_clear()?;
        Ok(())
    }

    pub fn receive_calls(&mut self) -> Result<Vec<String>, PeerError> {
        self.signaling.receive_calls()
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

    pub fn receive_remote_sdp(&mut self) -> Result<String, PeerError> {
        self.signaling.receive_sdp()?;
        let sdp = self.signaling.get_remote_sdp()?;
        Ok(sdp.to_string())
    }

    pub fn set_local_sdp(&mut self,
        session_id: &str,
        version: u32,
        medias: Vec<MediaDescription>,) -> Result<(), PeerError> {
        self.signaling.generate_offer(session_id, version, medias)?;
        Ok(())
    }
}
