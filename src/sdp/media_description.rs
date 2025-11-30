use crate::sdp::errors::ErrorSDP;
use crate::sdp::media_attribute::MediaAttribute;
use crate::logger::logger::SimpleLogger;
/// Representa la media stream (audio or video) within an SDP.
#[derive(Debug, PartialEq)]
pub struct MediaDescription {
    media_type: String,
    puerto: u16,
    protocolo: String,
    formatos: Vec<u8>,
    atributos: Vec<MediaAttribute>,
}

impl MediaDescription {
    pub fn new(
        media_type: String,
        puerto: u16,
        protocolo: String,
        formatos: Vec<u8>,
        atributos: Vec<MediaAttribute>,
    ) -> Result<Self, ErrorSDP> {
        if formatos.is_empty() {
            return Err(ErrorSDP::EstructuraInvalida(format!(
                "MediaDescription sin formatos para '{}'",
                media_type
            )));
        }
        Ok(Self {
            media_type,
            puerto,
            protocolo,
            formatos,
            atributos,
        })
    }

    /// Devuelve un iterador sobre los atributos (referencias a los MediaAttribute)
    pub fn atributos(&self) -> impl Iterator<Item = &MediaAttribute> {
        self.atributos.iter()
    }

    /// Inserta o reemplaza un atributo, delegando a funciones internas según el tipo detectado.
    pub fn insert_attribute(&mut self, clave: &str, valor: &str) {
        if let Some((key, payload_str)) = clave.split_once(':') {
            match key {
                "rtpmap" => self.insert_rtpmap(payload_str, valor),
                "fmtp" => self.insert_fmtp(payload_str, valor),
                "candidate" => self.append_candidate_line(valor),
                _ => self.insert_generic(clave, valor),
            }
        } else {
            match clave {
                "candidate" => self.append_candidate_line(valor),
                "sendrecv" | "sendonly" | "recvonly" | "inactive" => self.insert_direction(clave),
                _ => self.insert_generic(clave, valor),
            }
        }
    }

    // === Funciones privadas auxiliares ===

    /// Inserta o reemplaza un atributo RTPMAP por payload.
    fn insert_rtpmap(&mut self, payload_str: &str, valor: &str) {
        if let Ok(payload) = payload_str.parse::<u8>() {
            let new_attr = MediaAttribute::RtpMap {
                payload,
                codec: valor.to_string(),
            };
            if let Some(idx) = self.find_index(
                |a| matches!(a, MediaAttribute::RtpMap { payload: p, .. } if *p == payload),
            ) {
                self.atributos[idx] = new_attr;
            } else {
                self.atributos.push(new_attr);
            }
        }
    }

    /// Inserta o reemplaza un atributo FMTP por payload.
    fn insert_fmtp(&mut self, payload_str: &str, valor: &str) {
        if let Ok(payload) = payload_str.parse::<u8>() {
            let new_attr = MediaAttribute::Fmtp {
                payload,
                params: valor.to_string(),
            };
            if let Some(idx) = self.find_index(
                |a| matches!(a, MediaAttribute::Fmtp { payload: p, .. } if *p == payload),
            ) {
                self.atributos[idx] = new_attr;
            } else {
                self.atributos.push(new_attr);
            }
        }
    }

    /// Inserta o reemplaza un atributo de dirección (`sendrecv`, etc.)
    fn insert_direction(&mut self, clave: &str) {
        let new_attr = MediaAttribute::Direction(clave.to_string());
        if let Some(idx) = self.find_index(|a| matches!(a, MediaAttribute::Direction(_))) {
            self.atributos[idx] = new_attr;
        } else {
            self.atributos.push(new_attr);
        }
    }

    /// Inserta o reemplaza un atributo genérico `a=key:value`.
    fn insert_generic(&mut self, key: &str, value: &str) {
        let new_attr = MediaAttribute::Generic {
            key: key.to_string(),
            value: value.to_string(),
        };
        if let Some(idx) =
            self.find_index(|a| matches!(a, MediaAttribute::Generic { key: k, .. } if k == key))
        {
            self.atributos[idx] = new_attr;
        } else {
            self.atributos.push(new_attr);
        }
    }

    /// Busca el índice del primer atributo que cumpla una condición.
    fn find_index<F>(&self, pred: F) -> Option<usize>
    where
        F: FnMut(&MediaAttribute) -> bool,
    {
        self.atributos.iter().position(pred)
    }

    /// Agrega una línea de candidato al final (no reemplaza).
    pub fn append_candidate_line(&mut self, linea: &str) {
        self.atributos
            .push(MediaAttribute::Candidate(linea.to_string()));
    }

    // === Getters ===

    pub fn media_type(&self) -> &str {
        &self.media_type
    }

    pub fn puerto(&self) -> u16 {
        self.puerto
    }

    pub fn protocolo(&self) -> &str {
        &self.protocolo
    }

    pub fn formatos(&self) -> &[u8] {
        &self.formatos
    }
}
