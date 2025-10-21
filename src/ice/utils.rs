use crate::ice::candidate::Candidate;
use crate::ice::candidate_type::CandidateType;
use crate::ice::component::Component;
use crate::ice::errors::IceError;
use rand::distr::Alphanumeric;
use rand::{Rng, rng};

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

/// Convierte el string del componente en enum Component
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
        "relay" => Ok(CandidateType::Relayed),
        other => Err(IceError::InvalidFormat {
            context: format!("Unknown candidate type: {}", other),
        }),
    }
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

/// Construye el Candidate final con todos los campos
pub fn build_candidate_from_parts(
    parts: &[&str],
    related_address: Option<String>,
    related_port: Option<u16>,
    generation: u32,
) -> Result<Candidate, IceError> {
    let foundation = parts[0].to_string();
    let component = parse_component(parts[1])?;
    let transport = parts[2].to_string();
    let priority = parts[3]
        .parse::<u32>()
        .map_err(|_| IceError::InvalidFormat {
            context: format!("Invalid priority value: {}", parts[3]),
        })?;
    let address = parts[4].to_string();
    let port = parts[5]
        .parse::<u16>()
        .map_err(|_| IceError::InvalidFormat {
            context: format!("Invalid port value: {}", parts[5]),
        })?;
    let candidate_type = parse_candidate_type(parts[7])?;
    Ok(Candidate::new(
        foundation,
        component,
        candidate_type,
        address,
        port,
        transport,
        related_address,
        related_port,
        generation,
        priority,
        None, // <--- para candidatos remotos
    ))
}

pub fn make_candidate_pair_id(local_id: &str, remote_id: &str) -> String {
    format!("{}-{}", local_id, remote_id)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ice::candidate_type::CandidateType;
    use crate::ice::component::Component;

    #[test]
    fn test_parse_candidate_line_success() {
        let line = "a=candidate:foundation 1 UDP 12345 127.0.0.1 5000 typ host";
        let parts = parse_candidate_line(line).unwrap();
        assert_eq!(parts[0], "foundation");
        assert_eq!(parts[1], "1");
        assert_eq!(parts[2], "UDP");
        assert_eq!(parts[5], "5000");
        assert_eq!(parts[7], "host");
    }

    #[test]
    fn test_parse_candidate_line_failure() {
        let line = "invalid_line";
        let result = parse_candidate_line(line);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_component() {
        assert_eq!(parse_component("1").unwrap(), Component::RTP);
        assert_eq!(parse_component("2").unwrap(), Component::RTCP);
        assert!(parse_component("3").is_err());
    }

    #[test]
    fn test_parse_candidate_type() {
        assert_eq!(parse_candidate_type("host").unwrap(), CandidateType::Host);
        assert_eq!(
            parse_candidate_type("srflx").unwrap(),
            CandidateType::Reflexive
        );
        assert_eq!(
            parse_candidate_type("relay").unwrap(),
            CandidateType::Relayed
        );
        assert!(parse_candidate_type("unknown").is_err());
    }

    #[test]
    fn test_parse_optional_fields() {
        let parts = vec!["raddr", "1.2.3.4", "rport", "1234", "generation", "5"];
        let (raddr, rport, r#gen) = parse_optional_fields(&parts).unwrap();
        assert_eq!(raddr.unwrap(), "1.2.3.4");
        assert_eq!(rport.unwrap(), 1234);
        assert_eq!(r#gen, 5);
    }

    #[test]
    fn test_build_candidate_from_parts() {
        let parts = vec![
            "foundation",
            "1",
            "UDP",
            "12345",
            "127.0.0.1",
            "5000",
            "typ",
            "host",
        ];
        let cand = build_candidate_from_parts(&parts, None, None, 0).unwrap();
        assert_eq!(cand.foundation(), "foundation");
        assert_eq!(cand.component(), &Component::RTP);
        assert_eq!(cand.candidate_type(), &CandidateType::Host);
        assert_eq!(cand.port(), 5000);
        assert_eq!(cand.address(), "127.0.0.1");
    }

    #[test]
    fn test_make_candidate_pair_id() {
        let id = make_candidate_pair_id("local1", "remote1");
        assert_eq!(id, "local1-remote1");
    }
}
