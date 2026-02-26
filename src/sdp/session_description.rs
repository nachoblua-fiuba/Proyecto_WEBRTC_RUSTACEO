use crate::ice_stun::credentials::IceCredentials;
use crate::logging::logger::SimpleLogger;
use crate::sdp::errors::ErrorSDP;
use crate::sdp::media_attribute::MediaAttribute;
use crate::sdp::media_description::MediaDescription;
use crate::sdp::ssrc::Ssrc;
use crate::sdp::utils::{
    generar_sesion_respuesta, validar_media_compatible, validar_numero_medios,
};
use crate::sdp::utils::{parsear_linea, parsear_linea_origen, parsear_medio};

#[derive(Debug, PartialEq)]
pub struct SessionDescription {
    session_id: String,
    session_version: u32,
    media_descriptions: Vec<MediaDescription>,
}

impl SessionDescription {
    /// Crea una nueva oferta SDP con los parámetros dados.
    pub fn nueva_oferta(
        session_id: &str,
        session_version: u32,
        medias: Vec<MediaDescription>,
    ) -> Self {
        SessionDescription {
            session_id: session_id.to_string(),
            session_version,
            media_descriptions: medias,
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn session_version(&self) -> u32 {
        self.session_version
    }

    pub fn media_descriptions(&self) -> &[MediaDescription] {
        &self.media_descriptions
    }

    pub fn set_session_id(&mut self, id: String) {
        self.session_id = id;
    }

    pub fn set_session_version(&mut self, version: u32) {
        self.session_version = version;
    }

    pub fn set_media_descriptions(&mut self, medias: Vec<MediaDescription>) {
        self.media_descriptions = medias;
    }

    pub fn media_descriptions_iter_mut(&mut self) -> impl Iterator<Item = &mut MediaDescription> {
        self.media_descriptions.iter_mut()
    }

    /// Parsea una cadena de texto SDP para llenar la estructura de datos.
    pub fn parsear_cadena(texto_sdp: &str) -> Result<Self, ErrorSDP> {
        let mut lineas = texto_sdp.lines().peekable();
        let mut session_info = SessionDescription {
            session_id: String::new(),
            session_version: 0,
            media_descriptions: Vec::new(),
        };
        while let Some(linea) = lineas.next() {
            let linea = linea.trim();
            if linea.is_empty() {
                continue;
            }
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
            let logger = SimpleLogger::new("SessionDescription", "sdp.log");
            logger.error("Falta línea 'o=' en el SDP");
            return Err(ErrorSDP::CampoFaltante(
                "Línea 'o=' (origen de sesión) es requerida.".to_string(),
            ));
        }
        Ok(session_info)
    }

    ///Transforma a texto la SessionDescription
    pub fn to_str(&self) -> String {
        let mut sdp = String::new();
        sdp.push_str(&self.formatear_cabecera());
        for medio in self.media_descriptions() {
            sdp.push_str(&self.formatear_medio(medio));
        }
        sdp
    }

    /// Método que recibe otro SDP y verifica que ambos sean compatibles
    pub fn validate(&self, otra: &SessionDescription) -> Result<(), ErrorSDP> {
        validar_numero_medios(self.media_descriptions(), otra.media_descriptions())?;

        for (i, (media_actual, media_otra)) in self
            .media_descriptions()
            .iter()
            .zip(otra.media_descriptions())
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
        generar_sesion_respuesta(self.media_descriptions(), oferta_sdp)
    }

    fn formatear_cabecera(&self) -> String {
        format!(
            "v=0\r\no=- {} {} IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n",
            self.session_id(),
            self.session_version()
        )
    }

    fn formatear_medio(&self, medio: &MediaDescription) -> String {
        let mut s = String::new();
        let formatos_str: Vec<String> = medio.formatos().iter().map(|f| f.to_string()).collect();
        s.push_str(&format!(
            "m={} {} {} {}\r\n",
            medio.media_type(),
            medio.puerto(),
            medio.protocolo(),
            formatos_str.join(" ")
        ));
        s.push_str(&self.formatear_atributos(medio));
        s.push_str("\r\n"); // separador opcional
        s
    }

    fn formatear_atributos(&self, medio: &MediaDescription) -> String {
        let mut s = String::new();
        for attr in medio.atributos() {
            let linea = Self::formatear_atributo(attr);
            s.push_str(&linea);
            s.push_str("\r\n");
        }
        s
    }

    fn formatear_atributo(attr: &MediaAttribute) -> String {
        if let Some(payload) = attr.payload() {
            if let Some(codec) = attr.codec() {
                return format!("a=rtpmap:{} {}", payload, codec);
            } else if let Some(params) = attr.params() {
                return format!("a=fmtp:{} {}", payload, params);
            }
        } else if let Some(dir) = attr.direction() {
            return format!("a={}", dir);
        } else if let Some(c) = attr.candidate() {
            return format!("a={}", c);
        } else if let Some((id, attribute, value)) = attr.ssrc() {
            return format!("a=ssrc:{} {}:{}", id, attribute, value);
        } else if let Some((key, value)) = attr.key_value() {
            if value.is_empty() {
                return format!("a={}", key);
            } else {
                return format!("a={}:{}", key, value);
            }
        }
        String::new()
    }

    pub fn get_ssrcs(&self) -> Vec<Ssrc> {
        let mut ssrcs = Vec::new();

        for medio in &self.media_descriptions {
            for attr in medio.atributos() {
                if let Some((id, attribute, value)) = attr.ssrc() {
                    ssrcs.push(Ssrc::new(id, attribute, value));
                }
            }
        }

        ssrcs
    }

    pub fn create_credentials(&self) -> Result<IceCredentials, ErrorSDP> {
        let logger = SimpleLogger::new("SessionDescription", "sdp.log");
        let media = self.media_descriptions.first().ok_or_else(|| {
            logger.error("SDP sin medias para leer credenciales ICE");
            ErrorSDP::EstructuraInvalida("SDP sin medias para leer credenciales ICE".to_string())
        })?;

        let mut ufrag: Option<String> = None;
        let mut pwd: Option<String> = None;

        for attr in media.atributos() {
            if let Some((key, value)) = attr.key_value() {
                match key {
                    "ice-ufrag" => ufrag = Some(value.to_string()),
                    "ice-pwd" => pwd = Some(value.to_string()),
                    _ => {}
                }
            }
        }
        let ufrag = ufrag.ok_or_else(|| {
            logger.error("No se encontró 'ice-ufrag' en el SDP");
            ErrorSDP::EstructuraInvalida("No se encontró 'ice-ufrag' en el SDP".to_string())
        })?;

        let pwd = pwd.ok_or_else(|| {
            logger.error("No se encontró 'ice-pwd' en el SDP");
            ErrorSDP::EstructuraInvalida("No se encontró 'ice-pwd' en el SDP".to_string())
        })?;
        Ok(IceCredentials::new(ufrag, pwd))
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

        // Validación de sesión
        assert_eq!(resultado.session_id(), "1690000000");
        assert_eq!(resultado.session_version(), 1);

        // Validación del medio
        let media = resultado
            .media_descriptions()
            .first()
            .expect("Debe existir al menos un medio");
        assert_eq!(media.media_type(), "video");
        assert_eq!(media.puerto(), 50000);
        assert_eq!(media.protocolo(), "RTP/SAVPF");
        assert_eq!(media.formatos(), &[96]);

        // Validación de atributos
        let atributos: Vec<&MediaAttribute> = media.atributos().collect();
        assert_eq!(atributos.len(), 4);

        // Validación de atributos
        assert!(atributos.iter().any(
            |a| matches!(a, MediaAttribute::RtpMap { payload: 96, codec } if codec == "VP8/90000")
        ));
        assert!(
            atributos
                .iter()
                .any(|a| matches!(a, MediaAttribute::Candidate(c) if c.contains("192.168.1.10")))
        );
        assert!(atributos.iter().any(|a| matches!(a, MediaAttribute::Generic { key, value } if key == "fingerprint" && value == "sha-256 A0:B1:C2:D3:E4:F5:G6:H7")));
        assert!(
            atributos
                .iter()
                .any(|a| matches!(a, MediaAttribute::Direction(d) if d == "sendrecv"))
        );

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
        //Formatos: 8 (PCMA), 101 (DTMF) y 9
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

    #[test]
    fn test_compatibilidad_falla_por_formato() -> Result<(), ErrorSDP> {
        // 1. SDP Oferta: Solo soporta formato 0
        let sdp_oferta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50000 RTP/AVP 0\r\n\
              a=rtpmap:0 PCMU/8000\r\n",
        )?;

        // 2. SDP Respuesta: Solo soporta formato 8
        let sdp_respuesta = SessionDescription::parsear_cadena(
            "v=0\r\no=- 2 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
              m=audio 50001 RTP/AVP 8\r\n\
              a=rtpmap:8 PCMA/8000\r\n",
        )?;

        let resultado = sdp_oferta.validate(&sdp_respuesta);
        match resultado {
            Err(ErrorSDP::Incompatibilidad(mensaje_error)) => {
                assert!(
                    mensaje_error.contains("no hay formatos comunes"),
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

    #[test]
    fn test_generate_answer_completo() -> Result<(), ErrorSDP> {
        // SDP propio respuesta con varios formatos, candidatos y SSRC
        let self_sdp = SessionDescription::parsear_cadena(
            "v=0\r\n\
        o=- 100 1 IN IP4 127.0.0.1\r\n\
        s=-\r\n\
        t=0 0\r\n\
        m=audio 50010 RTP/AVP 0 8 101\r\n\
        a=rtpmap:0 PCMU/8000\r\n\
        a=rtpmap:8 PCMA/8000\r\n\
        a=rtpmap:101 telephone-event/8000\r\n\
        a=fmtp:101 0-16\r\n\
        a=candidate:1 1 udp 2130706431 192.168.1.10 50010 typ host\r\n\
        a=candidate:2 1 udp 2130706430 192.168.1.10 50012 typ host\r\n\
        a=sendrecv\r\n\
        a=ssrc:87654321 cname:userA@example.com\r\n\
        a=ssrc:87654321 msid:trackA 1234\r\n",
        )?;

        let oferta_sdp = SessionDescription::parsear_cadena(
            "v=0\r\n\
        o=- 1 1 IN IP4 127.0.0.1\r\n\
        s=-\r\n\
        t=0 0\r\n\
        m=audio 50000 RTP/AVP 8 101 9\r\n\
        a=rtpmap:8 PCMA/8000\r\n\
        a=rtpmap:101 telephone-event/8000\r\n\
        a=rtpmap:9 CN/8000\r\n\
        a=candidate:1 1 udp 2130706431 192.168.1.20 50000 typ host\r\n\
        a=sendrecv\r\n\
        a=ssrc:12345678 cname:userB@example.com\r\n\
        a=ssrc:12345678 msid:trackB 5678\r\n",
        )?;

        // Generar respuesta
        let respuesta = self_sdp.generate_answer(&oferta_sdp)?;

        // Verificaciones basicas
        assert_eq!(respuesta.session_id(), oferta_sdp.session_id());
        assert_eq!(respuesta.session_version(), oferta_sdp.session_version());

        let medio = &respuesta.media_descriptions()[0];

        // Formatos comunes: solo 8 y 101
        let formatos_esperados = vec![8, 101];
        let formatos_actual: Vec<u8> = medio.formatos().to_vec();
        assert_eq!(formatos_actual, formatos_esperados);

        assert!(
            medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 8, .. }))
        );
        assert!(
            medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 101, .. }))
        );
        assert!(
            medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::Candidate(_)))
        );
        assert!(
            medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::Direction(_)))
        );

        // Verificar SSRCs
        let ssrcs: Vec<(u32, String, String)> = medio
            .atributos()
            .filter_map(|a| {
                if let MediaAttribute::Ssrc {
                    id,
                    attribute,
                    value,
                } = a
                {
                    Some((*id, attribute.clone(), value.clone()))
                } else {
                    None
                }
            })
            .collect();

        // Debe contener solo los SSRCs locales
        assert!(
            ssrcs
                .iter()
                .any(|(id, attr, _)| *id == 87654321 && attr == "cname")
        );
        assert!(
            ssrcs
                .iter()
                .any(|(id, attr, _)| *id == 87654321 && attr == "msid")
        );
        assert!(!ssrcs.iter().any(|(id, _attr, _)| *id == 12345678));

        // Verificar atributos que no deberían estar
        assert!(
            !medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 0, .. }))
        );
        assert!(
            !medio
                .atributos()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 9, .. }))
        );

        Ok(())
    }
}
