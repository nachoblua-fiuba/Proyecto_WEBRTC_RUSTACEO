use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::candidate_type::CandidateType;
use crate::ice_stun::component::Component;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::stun_request::StunRequest;
use crate::ice_stun::stun_response::StunResponse;
use rand::Rng;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

/// Devuelve la IP principal de salida IPv4 del sistema
fn primary_ipv4() -> Option<String> {
    if let Ok(socket) = UdpSocket::bind("0.0.0.0:0")
        && socket.connect("8.8.8.8:80").is_ok()
        && let Ok(local_addr) = socket.local_addr()
        && let SocketAddr::V4(addr_v4) = local_addr
    {
        return Some(addr_v4.ip().to_string());
    }
    None
}

/// Devuelve la IP principal de salida IPv6 del sistema
fn primary_ipv6() -> Option<String> {
    if let Ok(socket) = UdpSocket::bind("[::]:0") {
        if socket.connect("[2001:4860:4860::8888]:80").is_ok() {
            if let Ok(local_addr) = socket.local_addr() {
                match local_addr {
                    SocketAddr::V4(addr_v4) => Some(addr_v4.ip().to_string()),
                    SocketAddr::V6(addr_v6) => Some(addr_v6.ip().to_string()),
                }
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    }
}

/// Devuelve todas las IPs locales disponibles (IPv4 + IPv6)
pub fn local_interfaces() -> Vec<String> {
    let mut interfaces = Vec::new();

    if let Some(ipv4) = primary_ipv4() {
        interfaces.push(ipv4);
    }

    if let Some(ipv6) = primary_ipv6()
        && !interfaces.contains(&ipv6)
    {
        interfaces.push(ipv6);
    }

    interfaces
}

pub fn create_simple_stun_binding_request() -> Vec<u8> {
    let mut transaction_id = [0u8; 12];
    rand::rng().fill(&mut transaction_id);
    let req = StunRequest::empty_for_parse(0x0001, transaction_id);
    req.to_bytes_minimal()
}

pub fn send_stun_request(
    socket: &UdpSocket,
    stun_server: SocketAddr,
    request_bytes: &[u8],
) -> Result<(), IceError> {
    socket.send_to(request_bytes, stun_server)?;
    Ok(())
}

pub fn receive_stun_response(socket: &UdpSocket) -> Result<Vec<u8>, IceError> {
    let mut buf = [0u8; 1500];
    socket.set_read_timeout(Some(Duration::from_secs(2)))?;
    let (len, _src) = socket.recv_from(&mut buf)?;
    Ok(buf[..len].to_vec())
}

pub fn extract_xor_mapped_address_from_response(bytes: &[u8]) -> Result<SocketAddr, IceError> {
    let resp = StunResponse::from_bytes(bytes)?;
    match resp.xor_mapped_address() {
        Some(addr) => Ok(*addr),
        None => Err(IceError::ParseError(
            "No XOR-MAPPED-ADDRESS found in STUN response".into(),
        )),
    }
}

pub fn create_reflexive_candidate(
    host_candidate: &Candidate,
    public_addr: SocketAddr,
) -> Candidate {
    Candidate::new_local(
        host_candidate.foundation().to_string(),
        host_candidate.component(),
        CandidateType::Reflexive,
        public_addr,
        host_candidate.socket().map(|s| Arc::clone(s)),
        rand::random::<u64>(),
        host_candidate.id().into(),
        Some(host_candidate.addr().ip()),
        Some(host_candidate.addr().port()),
    )
}

pub fn create_host_candidates_from_raw(
    host_raw: Vec<(String, u16, Component, UdpSocket)>,
    candidates: &mut Vec<Arc<Candidate>>,
) -> Result<(), IceError> {
    for (ip_str, port, component, socket) in host_raw {
        let ip: IpAddr = ip_str.parse()?;
        let addr = SocketAddr::new(ip, port);
        let id = rand::random::<u64>();
        let foundation = format!(
            "{}-{}-{}",
            CandidateType::Host.description(),
            component.index(),
            ip
        );
        let cand = Candidate::new_local(
            foundation,
            component,
            CandidateType::Host,
            addr,
            Some(Arc::new(socket)),
            id,
            None,
            None,
            None,
        );
        candidates.push(Arc::new(cand));
    }
    Ok(())
}
