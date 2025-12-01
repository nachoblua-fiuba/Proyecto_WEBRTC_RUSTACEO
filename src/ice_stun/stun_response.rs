use crate::ice_stun::errors::IceError;
use crate::ice_stun::utils_responses::{
    encode_fingerprint_placeholder, encode_message_integrity_placeholder, encode_username,
    encode_xor_mapped_address, parse_attributes, parse_header,
};
use std::fmt;
use std::net::SocketAddr;

#[derive(Debug, Clone)]
pub struct StunResponse {
    msg_type: u16,
    transaction_id: [u8; 12],

    xor_mapped_address: Option<SocketAddr>,

    username: Option<String>,

    has_message_integrity: bool,
    has_fingerprint: bool,
}

impl StunResponse {
    pub fn new(transaction_id: [u8; 12]) -> Self {
        Self {
            msg_type: 0x0101,
            transaction_id,
            xor_mapped_address: None,
            username: None,
            has_message_integrity: false,
            has_fingerprint: false,
        }
    }

    pub fn transaction_id(&self) -> [u8; 12] {
        self.transaction_id
    }

    pub fn xor_mapped_address(&self) -> &Option<SocketAddr> {
        &self.xor_mapped_address
    }

    pub fn set_xor_mapped_address(&mut self, addr: SocketAddr) {
        self.xor_mapped_address = Some(addr);
    }

    pub fn set_username(&mut self, u: String) {
        self.username = Some(u);
    }

    pub fn set_message_integrity(&mut self) {
        self.has_message_integrity = true;
    }

    pub fn set_fingerprint(&mut self) {
        self.has_fingerprint = true;
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, IceError> {
        let mut attrs = Vec::new();
        if let Some(addr) = self.xor_mapped_address {
            let attr = encode_xor_mapped_address(addr, &self.transaction_id)?;
            attrs.extend_from_slice(&attr);
        }
        if let Some(u) = &self.username {
            let attr = encode_username(u)?;
            attrs.extend_from_slice(&attr);
        }
        if self.has_message_integrity {
            attrs.extend_from_slice(&encode_message_integrity_placeholder());
        }
        if self.has_fingerprint {
            attrs.extend_from_slice(&encode_fingerprint_placeholder());
        }
        let body_len = attrs.len() as u16;
        let mut out = Vec::with_capacity(20 + attrs.len());
        out.extend_from_slice(&self.msg_type.to_be_bytes());
        out.extend_from_slice(&body_len.to_be_bytes());
        out.extend_from_slice(&[0x21, 0x12, 0xA4, 0x42]); // magic cookie
        out.extend_from_slice(&self.transaction_id);
        out.extend_from_slice(&attrs);
        Ok(out)
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self, IceError> {
        let (transaction_id, body_len) = parse_header(buf)?;
        let mut resp = StunResponse::new(transaction_id);
        parse_attributes(buf, body_len, &mut resp)?;

        Ok(resp)
    }
}

impl fmt::Display for StunResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "StunResponse {{")?;
        writeln!(f, "  msg_type: 0x{:04X}", self.msg_type)?;
        writeln!(f, "  transaction_id: {:02X?}", self.transaction_id)?;
        match &self.xor_mapped_address {
            Some(addr) => writeln!(f, "  xor_mapped_address: {}", addr)?,
            None => writeln!(f, "  xor_mapped_address: None")?,
        }
        match &self.username {
            Some(u) => writeln!(f, "  username: {}", u)?,
            None => writeln!(f, "  username: None")?,
        }
        writeln!(f, "  has_message_integrity: {}", self.has_message_integrity)?;
        writeln!(f, "  has_fingerprint: {}", self.has_fingerprint)?;
        writeln!(f, "}}")
    }
}
