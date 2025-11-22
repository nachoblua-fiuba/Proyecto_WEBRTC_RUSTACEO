use crate::ice_stun::errors::IceError;
use crate::ice_stun::utils_binding::{
    build_header, parse_attributes, parse_header, write_priority, write_use_candidate,
    write_username,
};

#[derive(Debug, Clone)]
pub struct StunRequest {
    msg_type: u16,
    transaction_id: [u8; 12],

    ufrag_local: String,
    ufrag_remote: String,

    // Atributos ICE
    priority: u32,
    use_candidate: bool,
    is_controlling: bool,

    // Flags opcionales
    has_message_integrity: bool,
    has_fingerprint: bool,
}

impl StunRequest {
    pub fn new_binding_request(
        transaction_id: [u8; 12],
        ufrag_local: String,
        ufrag_remote: String,
        priority: u32,
        use_candidate: bool,
        is_controlling: bool,
    ) -> Self {
        Self {
            msg_type: 0x0001,
            transaction_id,
            ufrag_local,
            ufrag_remote,
            priority,
            use_candidate,
            is_controlling,
            has_message_integrity: false,
            has_fingerprint: false,
        }
    }

    pub fn empty_for_parse(msg_type: u16, transaction_id: [u8; 12]) -> Self {
        Self {
            msg_type,
            transaction_id,
            ufrag_local: String::new(),
            ufrag_remote: String::new(),
            priority: 0,
            use_candidate: false,
            is_controlling: false,
            has_message_integrity: false,
            has_fingerprint: false,
        }
    }

    pub fn msg_type(&self) -> u16 {
        self.msg_type
    }
    pub fn transaction_id(&self) -> &[u8; 12] {
        &self.transaction_id
    }
    pub fn ufrag_local(&self) -> &str {
        &self.ufrag_local
    }
    pub fn ufrag_remote(&self) -> &str {
        &self.ufrag_remote
    }
    pub fn priority(&self) -> u32 {
        self.priority
    }
    pub fn use_candidate(&self) -> bool {
        self.use_candidate
    }
    pub fn is_controlling(&self) -> bool {
        self.is_controlling
    }
    pub fn has_message_integrity(&self) -> bool {
        self.has_message_integrity
    }
    pub fn has_fingerprint(&self) -> bool {
        self.has_fingerprint
    }

    pub fn set_ufrag_local(&mut self, ufrag: String) {
        self.ufrag_local = ufrag;
    }

    pub fn set_ufrag_remote(&mut self, ufrag: String) {
        self.ufrag_remote = ufrag;
    }

    pub fn set_priority(&mut self, priority: u32) {
        self.priority = priority;
    }

    pub fn set_use_candidate(&mut self) {
        self.use_candidate = true;
    }

    pub fn set_controlling(&mut self) {
        self.is_controlling = true;
    }

    pub fn set_controlled(&mut self) {
        self.is_controlling = false;
    }

    pub fn set_message_integrity(&mut self) {
        self.has_message_integrity = true;
    }

    pub fn set_fingerprint(&mut self) {
        self.has_fingerprint = true;
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, IceError> {
        if bytes.len() < 20 {
            return Err(IceError::ParseError("STUN header too short".into()));
        }
        let (msg_type, transaction_id, body_len) = parse_header(bytes)?;
        if bytes.len() < 20 + body_len {
            return Err(IceError::ParseError("Length mismatch".into()));
        }
        parse_attributes(bytes, msg_type, transaction_id)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut attrs = Vec::new();

        write_username(&self.ufrag_local, &self.ufrag_remote, &mut attrs);
        write_priority(self.priority, &mut attrs);
        write_use_candidate(self.is_controlling, self.use_candidate, &mut attrs);

        let header = build_header(self.msg_type, self.transaction_id, attrs.len() as u16);

        let mut msg = Vec::with_capacity(header.len() + attrs.len());
        msg.extend_from_slice(&header);
        msg.extend_from_slice(&attrs);

        msg
    }

    pub fn to_bytes_minimal(&self) -> Vec<u8> {
        let header = build_header(self.msg_type, self.transaction_id, 0);
        header
    }
}
