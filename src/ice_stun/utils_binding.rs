use crate::ice_stun::errors::IceError;
use crate::ice_stun::stun_request::StunRequest;

pub fn parse_username(val: &[u8]) -> Option<(String, String)> {
    std::str::from_utf8(val)
        .ok()?
        .split_once(':')
        .map(|(l, r)| (l.to_string(), r.to_string()))
}

pub fn parse_header(bytes: &[u8]) -> Result<(u16, [u8; 12], usize), IceError> {
    if bytes.len() < 20 {
        return Err(IceError::ParseError("STUN header too short".into()));
    }
    let msg_type = u16::from_be_bytes(
        bytes
            .get(0..2)
            .ok_or_else(|| IceError::ParseError("Missing msg_type bytes".into()))?
            .try_into()
            .map_err(|_| IceError::ParseError("Invalid msg_type slice".into()))?,
    );
    let body_len = u16::from_be_bytes(
        bytes
            .get(2..4)
            .ok_or_else(|| IceError::ParseError("Missing length bytes".into()))?
            .try_into()
            .map_err(|_| IceError::ParseError("Invalid length slice".into()))?,
    ) as usize;
    let transaction_id_slice = bytes
        .get(8..20)
        .ok_or_else(|| IceError::ParseError("Missing transaction id".into()))?;

    let transaction_id: [u8; 12] = transaction_id_slice
        .try_into()
        .map_err(|_| IceError::ParseError("Invalid transaction id slice".into()))?;

    Ok((msg_type, transaction_id, body_len))
}

pub fn parse_attributes(
    bytes: &[u8],
    msg_type: u16,
    transaction_id: [u8; 12],
) -> Result<StunRequest, IceError> {
    let mut req = StunRequest::empty_for_parse(msg_type, transaction_id);
    let mut pos = 20;
    let total_len = bytes.len();
    while pos + 4 <= total_len {
        let header = bytes
            .get(pos..pos + 4)
            .ok_or_else(|| IceError::ParseError("Incomplete attribute header".into()))?;
        let attr_type = u16::from_be_bytes(
            header[0..2]
                .try_into()
                .map_err(|_| IceError::ParseError("Invalid attribute type slice".into()))?,
        );
        let attr_len = u16::from_be_bytes(
            header[2..4]
                .try_into()
                .map_err(|_| IceError::ParseError("Invalid attribute length slice".into()))?,
        ) as usize;
        let end = pos + 4 + attr_len;
        if end > total_len {
            return Err(IceError::ParseError("Attribute length overflow".into()));
        }
        let value = bytes
            .get(pos + 4..end)
            .ok_or_else(|| IceError::ParseError("Invalid attribute value range".into()))?;
        parse_single_attribute(&mut req, attr_type, value)?;
        let padded = (attr_len + 3) & !3;
        pos += 4 + padded;
    }
    Ok(req)
}

pub fn parse_single_attribute(
    stun_request: &mut StunRequest,
    attr_type: u16,
    value: &[u8],
) -> Result<(), IceError> {
    match attr_type {
        0x0006 => {
            let (l, r) = parse_username(value)
                .ok_or_else(|| IceError::ParseError("Invalid USERNAME".into()))?;
            stun_request.set_ufrag_local(l);
            stun_request.set_ufrag_remote(r);
        }
        0x0024 => {
            if value.len() < 4 {
                return Err(IceError::ParseError("PRIORITY too short".into()));
            }
            let bytes: [u8; 4] = value
                .get(0..4)
                .ok_or_else(|| IceError::ParseError("Invalid PRIORITY length".into()))?
                .try_into()
                .map_err(|_| IceError::ParseError("Invalid PRIORITY".into()))?;
            let prio = u32::from_be_bytes(bytes);
            stun_request.set_priority(prio);
        }
        0x0025 => {
            stun_request.set_use_candidate();
        }
        0x802A => {
            stun_request.set_controlling();
        }
        0x8029 => {
            stun_request.set_controlled();
        }
        0x0008 => {
            stun_request.set_message_integrity();
        }
        0x8028 => {
            stun_request.set_fingerprint();
        }
        _ => {}
    }
    Ok(())
}

pub fn write_username(ufrag_local: &String, ufrag_remote: &String, out: &mut Vec<u8>) {
    let username = format!("{}:{}", ufrag_remote, ufrag_local);
    let value = username.as_bytes();
    out.extend_from_slice(&0x0006u16.to_be_bytes()); // TYPE = USERNAME
    out.extend_from_slice(&(value.len() as u16).to_be_bytes()); // LENGTH
    out.extend_from_slice(value); // VALUE
    let pad = (4 - (value.len() % 4)) % 4;
    out.extend(std::iter::repeat(0).take(pad));
}

pub fn write_priority(priority: u32, out: &mut Vec<u8>) {
    out.extend_from_slice(&0x0024u16.to_be_bytes()); // TYPE = PRIORITY
    out.extend_from_slice(&4u16.to_be_bytes()); // LENGTH
    out.extend_from_slice(&priority.to_be_bytes());
}

pub fn write_use_candidate(controlling: bool, use_candidate: bool, out: &mut Vec<u8>) {
    if use_candidate && controlling {
        out.extend_from_slice(&0x0025u16.to_be_bytes()); // TYPE = USE-CANDIDATE
        out.extend_from_slice(&0u16.to_be_bytes()); // LENGTH = 0
    }
}

pub fn build_header(msg_type: u16, transaction_id: [u8; 12], msg_length: u16) -> Vec<u8> {
    let mut hdr = Vec::with_capacity(20);
    hdr.extend_from_slice(&msg_type.to_be_bytes());
    hdr.extend_from_slice(&msg_length.to_be_bytes());
    hdr.extend_from_slice(&0x2112A442u32.to_be_bytes());
    hdr.extend_from_slice(&transaction_id);
    hdr
}
