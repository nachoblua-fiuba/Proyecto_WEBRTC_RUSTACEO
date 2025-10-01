use crate::sdp::errors::ErrorSDP;
use crate::sdp::utils::{parsear_linea, parsear_linea_origen, parsear_medio};
use crate::sdp::utils::{validar_media_compatible, validar_numero_medios, generar_sesion_respuesta};

use std::collections::HashMap;

/// Represents a complete SDP session description.
#[derive(Debug, PartialEq)]
pub struct SessionDescription {
    pub session_id: String,
    pub session_version: u32,
    pub media_descriptions: Vec<MediaDescription>,
}

/// Represents a media stream (audio or video) within an SDP.
#[derive(Debug, PartialEq, Clone)]
pub struct MediaDescription {
    pub media_type: String,
    pub puerto: u16,
    pub protocolo: String,
    pub formatos: String,
    pub atributos: HashMap<String, String>,
}

impl SessionDescription {
    /// Crea una nueva oferta SDP con los parámetros dados.
    pub fn nueva_oferta(session_id: &str, session_version: u32, medias: Vec<MediaDescription>) -> Self {
        SessionDescription {
            session_id: session_id.to_string(),
            session_version,
            media_descriptions: medias,
        }
    }

    /// Parsea una cadena de texto SDP para llenar la estructura de datos.
    pub fn parsear_cadena(texto_sdp: &str) -> Result<Self, ErrorSDP> {
        let mut lineas = texto_sdp.lines();
        let mut session_info = SessionDescription {
            session_id: String::new(),
            session_version: 0,
            media_descriptions: Vec::new(),
        };

        while let Some(linea) = lineas.next() {
            let (clave, valor) = parsear_linea(linea)?;
            match clave {
                "o" => parsear_linea_origen(valor, &mut session_info)?,
                "m" => {
                    let media_desc = parsear_medio(valor, &mut lineas)?;
                    session_info.media_descriptions.push(media_desc);
                }
                _ => {}
            }
        }

        if session_info.session_id.is_empty() {
            return Err(ErrorSDP::CampoFaltante(
                "Línea 'o=' (origen de sesión) es requerida.".to_string(),
            ));
        }

        Ok(session_info)
    }

    /// Convierte la estructura de datos SDP a string
    pub fn to_string(&self) -> String {
        let mut cadena_sdp = String::new();
        cadena_sdp.push_str("v=0\r\n");
        cadena_sdp.push_str(&format!(
            "o=- {} {} IN IP4 127.0.0.1\r\n",
            self.session_id, self.session_version
        ));
        cadena_sdp.push_str("s=-\r\n");
        cadena_sdp.push_str("t=0 0\r\n");
        for medio in &self.media_descriptions {
            cadena_sdp.push_str(&format!(
                "m={} {} {} {}\r\n",
                medio.media_type, medio.puerto, medio.protocolo, medio.formatos
            ));
            for (clave, valor) in &medio.atributos {
                cadena_sdp.push_str(&format!("{}:{}\r\n", clave, valor));
            }
        }
        cadena_sdp
    }

    /// Método que recibe otro SDP y verifica que ambos sean compatibles.
    // 1ro Verifica la cantidad de medios
    // 2do itera y verifica la compatibilidad de cada medio, protocolo y formto
    pub fn validate(&self, otra: &SessionDescription) -> Result<(), ErrorSDP> {
        validar_numero_medios(&self.media_descriptions, &otra.media_descriptions)?;

        for (i, (media_actual, media_otra)) in self
            .media_descriptions
            .iter()
            .zip(&otra.media_descriptions)
            .enumerate()
        {
            validar_media_compatible(media_actual, media_otra, i)?;
        }

        Ok(())
    }

    pub fn generate_answer(
        &self,
        oferta_sdp: &SessionDescription,
    ) -> Result<SessionDescription, ErrorSDP> {
        generar_sesion_respuesta(&self.media_descriptions, oferta_sdp)
    }
}

// tests ----------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;

    //  Test de Caso Válido
    #[test]
    fn test_parsear_cadena_sdp_valida() -> Result<(), ErrorSDP> {
        let sdp_ejemplo = "\
        v=0\r\n\
        o=- 1690000000 1 IN IP4 127.0.0.1\r\n\
        s=-\r\n\
        t=0 0\r\n\
        m=video 50000 RTP/SAVPF 96\r\n\
        a=rtpmap:96 VP8/90000\r\n\
        a=candidate:1 1 udp 2130706431 192.168.1.10 50000 typ host\r\n\
        a=fingerprint:sha-256 A0:B1:C2:D3:E4:F5:G6:H7\r\n\
        a=sendrecv\r\n";

        let resultado = SessionDescription::parsear_cadena(sdp_ejemplo)?;

        assert_eq!(resultado.session_id, "1690000000");
        assert_eq!(resultado.session_version, 1);

        let media = resultado.media_descriptions.get(0).unwrap();
        assert_eq!(media.puerto, 50000);
        assert_eq!(media.atributos.len(), 4);

        Ok(())
    }

    #[test]
    fn test_parsear_cadena_error_puerto_invalido() {
        let sdp_err = "\
        v=0\r\n\
        o=- 1 1 IN IP4 127.0.0.1\r\n\
        s=-\r\n\
        t=0 0\r\n\
        m=video PORTA RTP/SAVPF 96\r\n";

        let resultado = SessionDescription::parsear_cadena(sdp_err);

        assert!(resultado.is_err());
        let msg = resultado.unwrap_err().to_string();
        assert!(msg.contains("Puerto inválido"));
    }

    #[test]
    fn test_parsear_cadena_error_linea_malformada() {
        let sdp_err = "\
        v=0\r\n\
        o=- 1 1 IN IP4 127.0.0.1\r\n\
        s=-\r\n\
        LINEA_SIN_IGUAL\r\n\
        m=video 50000 RTP/SAVPF 96\r\n";

        let resultado = SessionDescription::parsear_cadena(sdp_err);
        let msg = resultado.unwrap_err().to_string();

        assert!(msg.contains("Línea malformada"));
    }

    #[test]
    fn test_parsear_cadena_error_o_faltante() {
        let sdp_err = "\
        v=0\r\n\
        s=-\r\n\
        t=0 0\r\n\
        m=video 50000 RTP/SAVPF 96\r\n";

        let resultado = SessionDescription::parsear_cadena(sdp_err);
        let msg = resultado.unwrap_err().to_string();

        assert!(msg.contains("Campo faltante"));
        assert!(msg.contains("Línea 'o=' (origen de sesión)"));
    }

    // ------------------Tests de Compatibilidad SDP ------------------

    /// Test que valida la compatibilidad entre dos SDP que comparten formatos.
    #[test]
    fn test_compatibilidad_exitosa() -> Result<(), ErrorSDP> {
        // 1. sesion_actual: (oferta)
        // Formatos: 0 (PCMU) y 8 (PCMA)
        let sdp_oferta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50000 RTP/AVP 0 8\r\n\
              a=rtpmap:0 PCMU/8000\r\na=rtpmap:8 PCMA/8000\r\n",
        )?;

        // sesion_otra: (respuesta)
        // // Formatos: 8 (PCMA), 101 (DTMF) y 9
        let sdp_respuesta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 2 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50001 RTP/AVP 8 101 9\r\n\
              a=rtpmap:8 PCMA/8000\r\na=rtpmap:101 telephone-event/8000\r\n",
        )?;

        let resultado = sdp_oferta.validate(&sdp_respuesta);
        // son compatibles porque comparten el formato 8
        match resultado {
            Ok(()) => {
                // Éxito
            }
            Err(e) => {
                panic!(
                    "Se esperaba que las sesiones fueran compatibles, pero falló con el error: {:?}",
                    e
                );
            }
        }
        Ok(())
    }

    /// Test que falla porque la Oferta y la Respuesta NO comparten formatos (payload types).
    #[test]
    fn test_compatibilidad_falla_por_formato() -> Result<(), ErrorSDP> {
        // 1. SDP Oferta: Solo soporta formato '0'
        let sdp_oferta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50000 RTP/AVP 0\r\n\
              a=rtpmap:0 PCMU/8000\r\n",
        )?;

        // 2. SDP Respuesta: Solo soporta formato '8'
        let sdp_respuesta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 2 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50001 RTP/AVP 8\r\n\
              a=rtpmap:8 PCMA/8000\r\n",
        )?;

        let resultado = sdp_oferta.validate(&sdp_respuesta);
        match resultado {
            Err(ErrorSDP::Incompatibilidad(mensaje_error)) => {
                assert!(
                    mensaje_error.contains("No se encontraron formatos comunes")
                        && mensaje_error.contains("Formato"),
                    "El mensaje de error no indica claramente el fallo de formatos comunes. Recibido: {}",
                    mensaje_error
                );
            }
            _ => {
                panic!(
                    "El test esperaba un ErrorSDP::Incompatibilidad por falta de formatos comunes, pero el resultado fue OK o un error distinto."
                );
            }
        }

        Ok(())
    }
}
