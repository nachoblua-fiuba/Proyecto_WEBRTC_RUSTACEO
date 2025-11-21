use std::collections::HashMap;
use std::fmt;

use crate::protocol::errors::ProtocolError;

/// Representa un mensaje del protocolo (tipo + payload clave/valor).
#[derive(Debug, Clone)]
pub struct Message {
    msg_type: String,
    payload: HashMap<String, String>,
}

impl Message {
    /// Crea un `Message` decodificando una cadena cruda.
    /// Formato esperado: `tipo|clave1=valor1;clave2=valor2;...`
    pub fn new(raw: &str) -> Result<Self, ProtocolError> {
        let msg_type = Self::parse_type(raw)?;
        let payload = Self::parse_payload(raw)?;
        Ok(Self { msg_type, payload })
    }

    pub fn insert(&mut self, key: String, value: String) {
        self.payload.insert(key, value);
    } 

    /// Extrae el tipo del mensaje.
    fn parse_type(raw: &str) -> Result<String, ProtocolError> {
        raw.trim()
            .splitn(2, '|')
            .next()
            .map(|s| s.to_string())
            .ok_or(ProtocolError::DecodeError("Missing message type".to_string()))
    }

    /// Extrae y convierte el payload en HashMap.
    fn parse_payload(raw: &str) -> Result<HashMap<String, String>, ProtocolError> {
        let payload_str = raw
            .trim()
            .splitn(2, '|')
            .nth(1)
            .ok_or(ProtocolError::DecodeError("Missing payload".to_string()))?;

        let mut payload = HashMap::new();
        for pair in payload_str.split(';') {
            if pair.trim().is_empty() {
                continue;
            }
            let mut kv = pair.splitn(2, '=');
            let key = kv
                .next()
                .ok_or_else(|| ProtocolError::DecodeError(format!("Malformed key in pair '{}'", pair)))?;
            let val = kv
                .next()
                .ok_or_else(|| ProtocolError::DecodeError(format!("Malformed value in pair '{}'", pair)))?;
            payload.insert(key.to_string(), val.to_string());
        }
        Ok(payload)
    }

    /// Codifica el mensaje a una representación de texto.
    pub fn encode(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        for (k, v) in &self.payload {
            // Escapamos caracteres reservados
            let key = k.replace(['|', ';'], "_");
            let val = v.replace(['|', ';'], "_");
            parts.push(format!("{}={}", key, val));
        }
        let encoded = format!("{}|{}", self.msg_type, parts.join(";"));
    
        // ====== DEBUG: PRINT 6 ======
        if self.msg_type == "answer" {
            println!("\n📤 MENSAJE ANSWER CODIFICADO:");
            println!("Longitud total: {} bytes", encoded.len());
            println!("Primeros 300 chars: {:?}", &encoded[..encoded.len().min(300)]);
            println!("Contiene \\n real (byte 10)? {}", encoded.as_bytes().contains(&10));
        }
        // ============================
        
        encoded
    }

    /// Devuelve el valor asociado a una clave, si existe.
    pub fn get(&self, key: &str) -> Option<&String> {
        self.payload.get(key)
    }
    /// Indica si el mensaje contiene una clave.
    pub fn has(&self, key: &str) -> bool {
        self.payload.contains_key(key)
    }

    pub fn get_type(&self) -> &String {
        &self.msg_type
    }

    pub fn get_payload(&self) -> &HashMap<String, String> {
        &self.payload
    }

    pub fn from_parts(msg_type: &str, payload: HashMap<String, String>) -> Self {
        Self {
            msg_type: msg_type.to_string(),
            payload,
        }
    }

    pub fn get_client_id(&self) -> Result<u64, ProtocolError> {
        match self.payload.get("id") {
            Some(val) => val
                .parse::<u64>()
                .map_err(|_| ProtocolError::DecodeError(format!("Invalid client id '{}'", val))),
            None => Err(ProtocolError::DecodeError("Missing client id".to_string())),
        }
    }
    pub fn extend_payload(&mut self, extra: HashMap<String, String>) {
        self.payload.extend(extra);
    }
}

impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.encode())
    }
}

