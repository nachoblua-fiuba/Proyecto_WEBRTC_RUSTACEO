use crate::ice_stun::errors::IceError;
use crate::ice_stun::stun_response::StunResponse;
use std::net::{Ipv6Addr, SocketAddr};

pub fn encode_xor_mapped_address(
    addr: SocketAddr,
    transaction_id: &[u8; 12],
) -> Result<Vec<u8>, IceError> {
    match addr {
        SocketAddr::V4(v4) => encode_xor_mapped_address_v4(v4),
        SocketAddr::V6(v6) => encode_xor_mapped_address_v6(v6, transaction_id),
    }
}

fn encode_xor_mapped_address_v4(v4: std::net::SocketAddrV4) -> Result<Vec<u8>, IceError> {
    let mut out = Vec::new();

    let ip = v4.ip().octets();
    let port = v4.port();

    out.extend_from_slice(&0x0020u16.to_be_bytes()); // XOR-MAPPED-ADDRESS
    out.extend_from_slice(&8u16.to_be_bytes()); // length

    out.push(0); // reserved
    out.push(0x01); // family = IPv4

    let xor_port = port ^ 0x2112;
    out.extend_from_slice(&xor_port.to_be_bytes());

    let magic = [0x21, 0x12, 0xA4, 0x42];
    for i in 0..4 {
        out.push(ip[i] ^ magic[i]);
    }

    Ok(out)
}

fn encode_xor_mapped_address_v6(
    v6: std::net::SocketAddrV6,
    transaction_id: &[u8; 12],
) -> Result<Vec<u8>, IceError> {
    let mut out = Vec::new();
    let ip = v6.ip().octets();
    let port = v6.port();
    out.extend_from_slice(&0x0020u16.to_be_bytes()); // attribute type
    out.extend_from_slice(&20u16.to_be_bytes()); // length
    out.push(0); // reserved
    out.push(0x02); // family = IPv6
    let xor_port = port ^ 0x2112;
    out.extend_from_slice(&xor_port.to_be_bytes());
    let magic = [0x21, 0x12, 0xA4, 0x42];
    for i in 0..16 {
        let key = if i < 4 {
            magic[i]
        } else {
            transaction_id[i - 4]
        };
        out.push(ip[i] ^ key);
    }
    Ok(out)
}

pub fn encode_username(username: &str) -> Result<Vec<u8>, IceError> {
    let value = username.as_bytes();
    let len = value.len();
    if len > u16::MAX as usize {
        return Err(IceError::ParseError("USERNAME too long".into()));
    }
    let padded_len = (len + 3) & !3;

    let mut out = Vec::with_capacity(4 + padded_len);
    out.extend_from_slice(&0x0006u16.to_be_bytes()); // USERNAME
    out.extend_from_slice(&(len as u16).to_be_bytes()); // length
    out.extend_from_slice(value); // value

    out.extend(std::iter::repeat_n(0, padded_len - len));

    Ok(out)
}

pub fn encode_message_integrity_placeholder() -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&0x0008u16.to_be_bytes());
    out.extend_from_slice(&20u16.to_be_bytes());
    out.extend_from_slice(&[0u8; 20]);
    out
}

pub fn encode_fingerprint_placeholder() -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&0x8028u16.to_be_bytes());
    out.extend_from_slice(&4u16.to_be_bytes());
    out.extend_from_slice(&[0u8; 4]);
    out
}

pub fn parse_xor_mapped_address(
    value: &[u8],
    transaction_id: &[u8; 12],
) -> Result<SocketAddr, IceError> {
    if value.len() < 4 {
        return Err(IceError::ParseError("XOR-MAPPED-ADDRESS too short".into()));
    }

    let family = value[1];
    let port = u16::from_be_bytes([value[2], value[3]]) ^ 0x2112;

    match family {
        0x01 => parse_xor_mapped_address_v4(value, port),
        0x02 => parse_xor_mapped_address_v6(value, port, transaction_id),
        _ => Err(IceError::ParseError("Unknown family in XOR-MAPPED".into())),
    }
}

fn parse_xor_mapped_address_v4(value: &[u8], port: u16) -> Result<SocketAddr, IceError> {
    if value.len() < 8 {
        return Err(IceError::ParseError("IPv4 XOR-MAPPED too short".into()));
    }

    let magic = [0x21, 0x12, 0xA4, 0x42];

    let mut ip = [0u8; 4];
    for i in 0..4 {
        ip[i] = value[4 + i] ^ magic[i];
    }

    Ok(SocketAddr::from((ip, port)))
}

fn parse_xor_mapped_address_v6(
    value: &[u8],
    port: u16,
    transaction_id: &[u8; 12],
) -> Result<SocketAddr, IceError> {
    if value.len() < 20 {
        return Err(IceError::ParseError("IPv6 XOR-MAPPED too short".into()));
    }

    let magic = [0x21, 0x12, 0xA4, 0x42];

    let mut ip = [0u8; 16];
    for i in 0..16 {
        let key = if i < 4 {
            magic[i]
        } else {
            transaction_id[i - 4]
        };
        ip[i] = value[4 + i] ^ key;
    }

    Ok(SocketAddr::new(Ipv6Addr::from(ip).into(), port))
}

fn parse_username(value: &[u8]) -> Result<String, IceError> {
    match std::str::from_utf8(value) {
        Ok(s) => Ok(s.to_string()),
        Err(_) => Err(IceError::ParseError("Invalid USERNAME encoding".into())),
    }
}

pub fn parse_header(buf: &[u8]) -> Result<([u8; 12], usize), IceError> {
    if buf.len() < 20 {
        return Err(IceError::ParseError("STUN message too short".into()));
    }
    let msg_type = u16::from_be_bytes([buf[0], buf[1]]);
    if msg_type != 0x0101 {
        return Err(IceError::ParseError(
            "Not a Binding Success Response".into(),
        ));
    }
    let body_len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
    if buf[4..8] != [0x21, 0x12, 0xA4, 0x42] {
        return Err(IceError::ParseError("Invalid magic cookie".into()));
    }
    let mut transaction_id = [0u8; 12];
    transaction_id.copy_from_slice(&buf[8..20]);
    Ok((transaction_id, body_len))
}

pub fn parse_attributes(
    buf: &[u8],
    body_len: usize,
    resp: &mut StunResponse,
) -> Result<(), IceError> {
    let mut pos = 20;
    let end = 20 + body_len;
    while pos + 4 <= buf.len() && pos < end {
        let attr_type = u16::from_be_bytes([buf[pos], buf[pos + 1]]);
        let attr_len = u16::from_be_bytes([buf[pos + 2], buf[pos + 3]]) as usize;
        let value_start = pos + 4;
        let value_end = value_start + attr_len;
        if value_end > buf.len() {
            return Err(IceError::ParseError("Attribute exceeds buffer".into()));
        }
        let value = &buf[value_start..value_end];
        parse_single_attribute(resp, attr_type, value)?;
        let padded_len = (attr_len + 3) & !3;
        pos = value_start + padded_len;
    }
    Ok(())
}

fn parse_single_attribute(
    resp: &mut StunResponse,
    attr_type: u16,
    value: &[u8],
) -> Result<(), IceError> {
    match attr_type {
        0x0020 => {
            let addr = parse_xor_mapped_address(value, &resp.transaction_id())?;
            resp.set_xor_mapped_address(addr);
        }
        0x0006 => {
            let username = parse_username(value)?;
            resp.set_username(username);
        }
        0x0008 => {
            resp.set_message_integrity();
        }
        0x8028 => {
            resp.set_fingerprint();
        }
        _ => {}
    }
    Ok(())
}
