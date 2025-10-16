use std::fmt;

#[derive(Debug)]
pub enum ErrorSDP {
    FormatoInvalido(String),
    NumeroInvalido(String),
    CampoFaltante(String),
    EstructuraInvalida(String),
    Incompatibilidad(String),
}

/// Devuelve un mensaje de error legible a partir de un ErrorSDP.
pub fn obtener_mensaje_error_sdp(err: &ErrorSDP) -> String {
    match err {
        ErrorSDP::FormatoInvalido(detalles) => {
            format!("Error de Formato SDP: {}", detalles)
        }
        ErrorSDP::NumeroInvalido(detalles) => {
            format!("Error Numérico (Valor no válido): {}", detalles)
        }
        ErrorSDP::CampoFaltante(detalles) => {
            format!("Error Campo faltante: {}", detalles)
        }
        ErrorSDP::EstructuraInvalida(detalles) => {
            format!("Error de Estructura (Línea incompleta): {}", detalles)
        }
        ErrorSDP::Incompatibilidad(detalles) => {
            format!("Error de Compatibilidad SDP: {}", detalles)
        }
    }
}

impl fmt::Display for ErrorSDP {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", obtener_mensaje_error_sdp(self))
    }
}

impl From<std::num::ParseIntError> for ErrorSDP {
    fn from(e: std::num::ParseIntError) -> Self {
        ErrorSDP::NumeroInvalido(format!("Número inválido: {}", e))
    }
}

impl std::error::Error for ErrorSDP {}
