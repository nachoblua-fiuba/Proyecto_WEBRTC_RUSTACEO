use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::state::CandidatePairState;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::time::Instant;

pub struct CandidatePair {
    id: u64,
    local: Arc<Candidate>,
    remote: Arc<Candidate>,
    state: CandidatePairState,
    priority: u64,
    nominated: bool,
    valid: bool,
    retransmissions: u32,
    next_check: Option<Instant>,
}

impl CandidatePair {
    pub fn new(id: u64, local: Arc<Candidate>, remote: Arc<Candidate>, controlling: bool) -> Self {
        let priority = Self::compute_priority(&local, &remote, controlling);

        CandidatePair {
            id,
            local,
            remote,
            state: CandidatePairState::Frozen,
            priority,
            nominated: false,
            valid: false,
            retransmissions: 0,
            next_check: None,
        }
    }

    fn compute_priority(local: &Candidate, remote: &Candidate, controlling: bool) -> u64 {
        let g = local.priority() as u64;
        let d = remote.priority() as u64;

        let (max_v, min_v) = if g >= d { (g, d) } else { (d, g) };

        let tie_break = if controlling {
            if g > d { 1 } else { 0 }
        } else {
            if d > g { 1 } else { 0 }
        };
        ((max_v as u128) << 32 | ((min_v as u128) << 1) | (tie_break as u128)) as u64
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.remote.addr()
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn local(&self) -> &Arc<Candidate> {
        &self.local
    }

    pub fn remote(&self) -> &Arc<Candidate> {
        &self.remote
    }

    pub fn state(&self) -> &CandidatePairState {
        &self.state
    }

    pub fn priority(&self) -> u64 {
        self.priority
    }

    pub fn is_nominated(&self) -> bool {
        self.nominated
    }

    pub fn is_valid(&self) -> bool {
        self.valid
    }

    pub fn next_check(&self) -> Option<Instant> {
        self.next_check
    }

    pub fn set_state(&mut self, new_state: CandidatePairState) {
        self.state = new_state;
    }

    pub fn mark_succeeded(&mut self) {
        self.state = CandidatePairState::Succeeded;
        self.valid = true;
    }

    pub fn schedule_next_check(&mut self, when: Instant) {
        self.next_check = Some(when);
    }

    pub fn clear_next_check(&mut self) {
        self.next_check = None;
    }

    pub fn increment_retransmissions(&mut self) {
        self.retransmissions += 1;
    }

    pub fn retransmissions(&self) -> u32 {
        self.retransmissions
    }

    pub fn nominate(&mut self) {
        self.nominated = true;
    }

    pub fn is_nominatable(&self) -> bool {
        self.valid && !self.nominated
    }

    pub fn local_socket(&self) -> Option<&Arc<UdpSocket>> {
        self.local.socket()
    }

    pub fn tuple(&self) -> (SocketAddr, SocketAddr) {
        (self.local.addr(), self.remote.addr())
    }

    pub fn is_frozen(&self) -> bool {
        matches!(self.state, CandidatePairState::Frozen)
    }

    pub fn ready_for_check(&self, now: Instant) -> bool {
        match self.next_check {
            Some(t) => t <= now,
            None => false,
        }
    }

    pub fn mark_failed(&mut self) {
        self.state = CandidatePairState::Failed;
    }

    /// Devuelve la prioridad del candidato local (conveniencia).
    pub fn local_candidate_priority(&self) -> u32 {
        self.local.priority()
    }

    /// Devuelve la prioridad del candidato remoto (conveniencia).
    pub fn remote_candidate_priority(&self) -> u32 {
        self.remote.priority()
    }

    /// Comprueba si este CandidatePair coincide con una request entrante.
    pub fn matches_incoming(
        &self,
        socket_local: SocketAddr,
        _src: SocketAddr,
        priority: Option<u32>,
    ) -> bool {
        let local_socket_matches = match self.local.socket() {
            Some(sock) => match sock.local_addr() {
                Ok(a) => a == socket_local,
                Err(_) => false,
            },
            None => {
                let local_addr = self.local.addr();
                local_addr.ip() == socket_local.ip() && local_addr.port() == socket_local.port()
            }
        };
        if !local_socket_matches {
            return false;
        }
        if let Some(req_prio) = priority {
            if self.remote.priority() != req_prio {
                return false;
            }
        }
        true
    }
}
