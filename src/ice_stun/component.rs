// component.rs
use crate::ice_stun::errors::IceError;

/// Enum que representa los componentes de transporte de un candidato ICE
/// RTP para medios y RTCP para control/feedback
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum Component {
    RTP,  // Flujo de medios
    RTCP, // Flujo de control
}

impl Component {
    /// Devuelve una descripción legible del componente
    pub fn description(&self) -> &'static str {
        match self {
            Component::RTP => "RTP",
            Component::RTCP => "RTCP",
        }
    }

    /// Convierte un índice en un componente. Retorna IceError si el índice no es válido
    pub fn from_index(index: u8) -> Result<Self, IceError> {
        match index {
            0 => Ok(Component::RTP),
            1 => Ok(Component::RTCP),
            _ => Err(IceError::InvalidComponentIndex(index)),
        }
    }

    /// Retorna un índice para el componente
    pub fn index(&self) -> u8 {
        match self {
            Component::RTP => 0,
            Component::RTCP => 1,
        }
    }
}
