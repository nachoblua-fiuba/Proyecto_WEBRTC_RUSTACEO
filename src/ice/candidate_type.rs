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
    Relayed,   // Obtenida vía TURN
}

impl CandidateType {
    /// Devuelve la prioridad base del candidato según su tipo.
    pub fn priority(&self) -> u32 {
        match self {
            CandidateType::Host => PRIORITY_HOST,
            CandidateType::Reflexive => PRIORITY_REFLEXIVE,
            CandidateType::Relayed => PRIORITY_RELAYED,
        }
    }

    /// Devuelve una descripción legible del tipo de candidato.
    pub fn description(&self) -> &'static str {
        match self {
            CandidateType::Host => "Host",
            CandidateType::Reflexive => "Reflexive",
            CandidateType::Relayed => "Relayed",
        }
    }

    pub fn is_reflexive(&self) -> bool {
        matches!(self, CandidateType::Reflexive)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_priority_host() {
        assert_eq!(CandidateType::Host.priority(), PRIORITY_HOST);
    }

    #[test]
    fn test_priority_reflexive() {
        assert_eq!(CandidateType::Reflexive.priority(), PRIORITY_REFLEXIVE);
    }

    #[test]
    fn test_priority_relayed() {
        assert_eq!(CandidateType::Relayed.priority(), PRIORITY_RELAYED);
    }

    #[test]
    fn test_description_host() {
        assert_eq!(CandidateType::Host.description(), "Host");
    }

    #[test]
    fn test_description_reflexive() {
        assert_eq!(CandidateType::Reflexive.description(), "Reflexive");
    }

    #[test]
    fn test_description_relayed() {
        assert_eq!(CandidateType::Relayed.description(), "Relayed");
    }

    #[test]
    fn test_candidate_type_priority_and_description() {
        let cases = [
            (CandidateType::Host, PRIORITY_HOST, "Host"),
            (CandidateType::Reflexive, PRIORITY_REFLEXIVE, "Reflexive"),
            (CandidateType::Relayed, PRIORITY_RELAYED, "Relayed"),
        ];

        for (candidate_type, expected_priority, expected_description) in cases {
            assert_eq!(
                candidate_type.priority(),
                expected_priority,
                "Priority mismatch for {:?}",
                candidate_type
            );
            assert_eq!(
                candidate_type.description(),
                expected_description,
                "Description mismatch for {:?}",
                candidate_type
            );
        }
    }
}
