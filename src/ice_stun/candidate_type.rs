// candidate_type.rs

/// Prioridades base de los tipos de candidato
pub const PRIORITY_HOST: u32 = 126;
pub const PRIORITY_REFLEXIVE: u32 = 100;
pub const PRIORITY_RELAYED: u32 = 80;

/// Tipo de candidato en ICE
#[derive(Debug, Eq, PartialEq, Hash, Clone)]
pub enum CandidateType {
    Host,      // Dirección local
    Reflexive, // Obtenida vía STUN
}

impl CandidateType {
    /// Devuelve la prioridad base del candidato según su tipo.
    pub fn priority(&self) -> u32 {
        match self {
            CandidateType::Host => PRIORITY_HOST,
            CandidateType::Reflexive => PRIORITY_REFLEXIVE,
        }
    }

    /// Devuelve una descripción legible del tipo de candidato.
    pub fn description(&self) -> &'static str {
        match self {
            CandidateType::Host => "Host",
            CandidateType::Reflexive => "Reflexive",
        }
    }

    pub fn is_reflexive(&self) -> bool {
        matches!(self, CandidateType::Reflexive)
    }

    pub fn is_host(&self) -> bool {
        matches!(self, CandidateType::Host)
    }
}
