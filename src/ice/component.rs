// component.rs
use crate::ice::errors::IceError;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ice::errors::IceError;

    #[test]
    fn test_from_index_valid() {
        assert_eq!(Component::from_index(0).unwrap(), Component::RTP);
        assert_eq!(Component::from_index(1).unwrap(), Component::RTCP);
    }

    #[test]
    fn test_from_index_invalid() {
        let err = Component::from_index(2).unwrap_err();
        match err {
            IceError::InvalidComponentIndex(idx) => assert_eq!(idx, 2),
            _ => panic!("Expected InvalidComponentIndex error"),
        }

        let err = Component::from_index(255).unwrap_err();
        match err {
            IceError::InvalidComponentIndex(idx) => assert_eq!(idx, 255),
            _ => panic!("Expected InvalidComponentIndex error"),
        }
    }

    #[test]
    fn test_index_method() {
        assert_eq!(Component::RTP.index(), 0);
        assert_eq!(Component::RTCP.index(), 1);
    }

    #[test]
    fn test_description() {
        assert_eq!(Component::RTP.description(), "RTP");
        assert_eq!(Component::RTCP.description(), "RTCP");
    }
}
