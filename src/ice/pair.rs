use crate::ice::candidate::Candidate;
use crate::ice::state::CandidatePairState;
use std::fmt;
use std::hash::{Hash, Hasher};

pub struct CandidatePair {
    local: String,
    remote: String,
    priority: u64,
    state: CandidatePairState,
}

impl CandidatePair {
    /// Crea un nuevo CandidatePair a partir de los IDs y las referencias a los candidatos.
    pub fn new(
        local_id: String,
        remote_id: String,
        local: &Candidate,
        remote: &Candidate,
        controlling: bool,
    ) -> Self {
        let priority = Self::calc_priority_internal(local, remote, controlling);

        CandidatePair {
            local: local_id,
            remote: remote_id,
            priority,
            state: CandidatePairState::Frozen,
        }
    }

    /// Calcula la prioridad del par según el rol controlling.
    fn calc_priority_internal(local: &Candidate, remote: &Candidate, controlling: bool) -> u64 {
        let g = local.priority() as u128;
        let d = remote.priority() as u128;

        if controlling {
            ((1u128 << 32) * std::cmp::min(g, d)
                + 2 * std::cmp::max(g, d)
                + if g > d { 1 } else { 0 }) as u64
        } else {
            ((1u128 << 32) * std::cmp::min(g, d)
                + 2 * std::cmp::max(g, d)
                + if d > g { 1 } else { 0 }) as u64
        }
    }

    /// Devuelve un identificador único compuesto por los IDs locales y remotos.
    pub fn unique_id(&self) -> String {
        format!("{}-{}", self.local, self.remote)
    }

    /// Devuelve la prioridad del par.
    pub fn priority(&self) -> u64 {
        self.priority
    }

    /// Devuelve el estado actual del par.
    pub fn state(&self) -> &CandidatePairState {
        &self.state
    }

    /// Intenta actualizar el estado del par de forma segura.
    pub fn set_state(&mut self, new_state: CandidatePairState) {
        self.state = new_state;
    }

    /// Devuelve los IDs de los candidatos.
    pub fn local_id(&self) -> &str {
        &self.local
    }

    pub fn remote_id(&self) -> &str {
        &self.remote
    }
}

impl fmt::Debug for CandidatePair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CandidatePair")
            .field("local", &self.local)
            .field("remote", &self.remote)
            .field("priority", &self.priority)
            .field("state", &self.state)
            .finish()
    }
}

impl Hash for CandidatePair {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.unique_id().hash(state);
    }
}

impl PartialEq for CandidatePair {
    fn eq(&self, other: &Self) -> bool {
        self.unique_id() == other.unique_id()
    }
}

impl Eq for CandidatePair {}

