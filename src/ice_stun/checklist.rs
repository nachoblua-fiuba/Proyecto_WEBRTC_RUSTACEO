use crate::ice_stun::component::Component;
use crate::ice_stun::pair::CandidatePair;
use crate::ice_stun::state::CandidatePairState;
use std::collections::HashMap;
use std::net::UdpSocket;
use std::sync::Arc;

pub struct CheckList {
    component: Component,
    controlling: bool,
    aggressive_nomination: bool,

    pairs: Vec<CandidatePair>,
}

impl CheckList {
    pub fn new(
        component: Component,
        pairs: Vec<CandidatePair>,
        aggressive_nomination: bool,
    ) -> Self {
        let mut checklist = Self {
            component,
            controlling: true,
            aggressive_nomination,
            pairs,
        };
        checklist.sort_pairs();
        checklist
    }

    pub fn component(&self) -> &Component {
        &self.component
    }

    pub fn is_controlling(&self) -> bool {
        self.controlling
    }

    pub fn is_aggressive_nomination(&self) -> bool {
        self.aggressive_nomination
    }

    pub fn pairs_mut(&mut self) -> &mut Vec<CandidatePair> {
        &mut self.pairs
    }

    pub fn sort_pairs(&mut self) {
        self.pairs.sort_by(|a, b| b.priority().cmp(&a.priority()));
    }

    pub fn add_pair(&mut self, pair: CandidatePair) {
        self.pairs.push(pair);
        self.sort_pairs();
    }

    pub fn iter_pairs(&mut self) -> impl Iterator<Item = &mut CandidatePair> {
        let active_foundations: Vec<String> = self
            .pairs
            .iter()
            .filter(|p| {
                matches!(
                    p.state(),
                    CandidatePairState::Pending
                        | CandidatePairState::InProgress
                        | CandidatePairState::Succeeded
                )
            })
            .map(|p| p.local().foundation().to_string())
            .collect();

        let aggressive = self.aggressive_nomination;

        self.pairs.iter_mut().filter(move |p| match p.state() {
            CandidatePairState::Frozen => {
                aggressive || !active_foundations.contains(&p.local().foundation().to_string())
            }
            CandidatePairState::Pending => true,
            _ => false,
        })
    }

    /// Marca par como succeeded
    pub fn mark_succeeded(&mut self, id: u64) {
        if let Some(pair) = self.pairs.iter_mut().find(|p| p.id() == id) {
            pair.mark_succeeded();
        }
    }

    /// Marca par como failed
    pub fn mark_failed(&mut self, id: u64) {
        if let Some(pair) = self.pairs.iter_mut().find(|p| p.id() == id) {
            pair.set_state(CandidatePairState::Failed);
        }
    }

    /// Marca un par como Pending / InProgress (cuando empieza el check)
    pub fn mark_pending(&mut self, id: u64) {
        if let Some(pair) = self.pairs.iter_mut().find(|p| p.id() == id) {
            pair.set_state(CandidatePairState::Pending);
        }
    }

    pub fn pairs(&self) -> &Vec<CandidatePair> {
        &self.pairs
    }

    pub fn valid_pair(&self) -> Option<&CandidatePair> {
        self.pairs.iter().find(|p| p.is_valid())
    }

    pub fn has_nominated(&self) -> bool {
        self.pairs.iter().any(|p| p.is_nominated())
    }

    pub fn unique_sockets(&self) -> Vec<Arc<UdpSocket>> {
        let mut map: HashMap<std::net::SocketAddr, Arc<UdpSocket>> = HashMap::new();
        let mut try_insert = |sock: &Arc<UdpSocket>| {
            if let Ok(addr) = sock.local_addr() {
                map.entry(addr).or_insert_with(|| Arc::clone(sock));
            }
        };
        for pair in &self.pairs {
            if let Some(sock) = pair.local_socket() {
                try_insert(sock);
            }
        }
        map.into_iter().map(|(_, v)| v).collect()
    }
}
