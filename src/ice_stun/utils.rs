use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::candidate_type::CandidateType;
use crate::ice_stun::component::Component;
use crate::ice_stun::errors::IceError;

use rand::distr::Alphanumeric;
use rand::{Rng, rng};
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

pub fn parse_generation(parts: &[&str]) -> Result<(u32, usize), IceError> {
    if parts.is_empty() {
        return Ok((0, 0));
    }
    if parts[0] == "generation" {
        if parts.len() > 1 {
            let value = parts[1]
                .parse::<u32>()
                .map_err(|_| IceError::InvalidFormat {
                    context: "Invalid generation value".to_string(),
                })?;
            return Ok((value, 2));
        } else {
            return Err(IceError::InvalidFormat {
                context: "generation without value".to_string(),
            });
        }
    }
    Ok((0, 0))
}

pub fn parse_raddr(parts: &[&str]) -> Result<(Option<String>, usize), IceError> {
    if parts.is_empty() {
        return Ok((None, 0));
    }
    if parts[0] == "raddr" {
        if parts.len() > 1 {
            return Ok((Some(parts[1].to_string()), 2));
        } else {
            return Err(IceError::InvalidFormat {
                context: "raddr without value".to_string(),
            });
        }
    }
    Ok((None, 0))
}

pub fn parse_rport(parts: &[&str]) -> Result<(Option<u16>, usize), IceError> {
    if parts.is_empty() {
        return Ok((None, 0));
    }
    if parts[0] == "rport" {
        if parts.len() > 1 {
            let value = parts[1]
                .parse::<u16>()
                .map_err(|_| IceError::InvalidFormat {
                    context: "Invalid rport value".to_string(),
                })?;
            return Ok((Some(value), 2));
        } else {
            return Err(IceError::InvalidFormat {
                context: "rport without value".to_string(),
            });
        }
    }
    Ok((None, 0))
}

/// Función principal que recorre los tokens opcionales
pub fn parse_optional_fields(
    parts: &[&str],
) -> Result<(Option<String>, Option<u16>, u32), IceError> {
    let mut related_address: Option<String> = None;
    let mut related_port: Option<u16> = None;
    let mut generation: u32 = 0;
    let mut i = 0;
    while i < parts.len() {
        let (raddr, consumed_raddr) = parse_raddr(&parts[i..])?;
        if raddr.is_some() {
            related_address = raddr;
            i += consumed_raddr;
            continue;
        }
        let (rport, consumed_rport) = parse_rport(&parts[i..])?;
        if rport.is_some() {
            related_port = rport;
            i += consumed_rport;
            continue;
        }
        let (r#gen, consumed_gen) = parse_generation(&parts[i..])?;
        if r#gen != 0 {
            generation = r#gen;
            i += consumed_gen;
            continue;
        }
        i += 1;
    }
    Ok((related_address, related_port, generation))
}

/// Valida que la línea comience con "a=candidate:" y la divide en tokens
pub fn parse_candidate_line(line: &str) -> Result<Vec<&str>, IceError> {
    let trimmed = line.trim();
    if !trimmed.starts_with("a=candidate:") {
        return Err(IceError::InvalidFormat {
            context: format!("Line does not start with 'a=candidate:': {}", line),
        });
    }
    let parts: Vec<&str> = trimmed["a=candidate:".len()..].split_whitespace().collect();
    if parts.len() < 8 {
        return Err(IceError::InvalidFormat {
            context: format!("Candidate line has too few parts: {}", line),
        });
    }
    Ok(parts)
}

pub fn build_candidate_from_parts(
    parts: &[&str],
    related_address: Option<String>,
    related_port: Option<u16>,
    _generation: u32,
) -> Result<Candidate, IceError> {
    let foundation = parts[0].to_string();
    let component = parse_component(parts[1])?;
    let priority = parts[3]
        .parse::<u32>()
        .map_err(|_| IceError::InvalidFormat {
            context: format!("Invalid priority value: {}", parts[3]),
        })?;
    let ip = IpAddr::from_str(parts[4]).map_err(|_| IceError::InvalidFormat {
        context: format!("Invalid IP address: {}", parts[4]),
    })?;
    let port = parts[5]
        .parse::<u16>()
        .map_err(|_| IceError::InvalidFormat {
            context: format!("Invalid port value: {}", parts[5]),
        })?;
    let addr = SocketAddr::new(ip, port);
    let candidate_type = parse_candidate_type(parts[7])?;
    let related_ip = match related_address {
        Some(s) => Some(IpAddr::from_str(&s).map_err(|_| IceError::InvalidFormat {
            context: format!("Invalid related address: {}", s),
        })?),
        None => None,
    };
    Ok(Candidate::new_remote(
        foundation,
        component,
        candidate_type,
        addr,
        priority,
        rand::random(),
        related_ip,
        related_port,
    ))
}

pub fn parse_component(part: &str) -> Result<Component, IceError> {
    match part {
        "1" => Ok(Component::RTP),
        "2" => Ok(Component::RTCP),
        other => Err(IceError::InvalidFormat {
            context: format!("Unknown component: {}", other),
        }),
    }
}

/// Convierte el string del tipo de candidato en enum CandidateType
pub fn parse_candidate_type(part: &str) -> Result<CandidateType, IceError> {
    match part {
        "host" => Ok(CandidateType::Host),
        "srflx" => Ok(CandidateType::Reflexive),
        other => Err(IceError::InvalidFormat {
            context: format!("Unknown candidate type: {}", other),
        }),
    }
}

pub fn generate_ufrag() -> String {
    rng()
        .sample_iter(&Alphanumeric)
        .take(8)
        .map(char::from)
        .collect()
}

pub fn generate_pwd() -> String {
    rng()
        .sample_iter(&Alphanumeric)
        .take(24)
        .map(char::from)
        .collect()
}
