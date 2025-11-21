use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::component::Component;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::utils_gatherer::{
    create_reflexive_candidate, create_simple_stun_binding_request,
    extract_xor_mapped_address_from_response, local_interfaces, receive_stun_response,
    send_stun_request,
};
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;

/// Devuelve (ip, puerto, socket) para el componente RTP
pub fn gather_rtp_candidates() -> Result<Vec<(String, u16, UdpSocket)>, IceError> {
    let mut candidates = Vec::new();
    let interfaces = local_interfaces(); // Vec<String>

    for ip in interfaces {
        let rtp_socket =
            UdpSocket::bind((ip.as_str(), 0)).map_err(|e| IceError::GatheringFailed {
                source: Some(format!("Failed to bind RTP socket: {}", e)),
            })?;

        let rtp_addr = rtp_socket
            .local_addr()
            .map_err(|e| IceError::GatheringFailed {
                source: Some(format!("Failed to get RTP socket address: {}", e)),
            })?;

        candidates.push((ip.clone(), rtp_addr.port(), rtp_socket));
    }

    Ok(candidates)
}

/// Devuelve (ip, puerto, socket) para el componente RTCP
pub fn gather_rtcp_candidates() -> Result<Vec<(String, u16, UdpSocket)>, IceError> {
    let mut candidates = Vec::new();
    let interfaces = local_interfaces(); // Vec<String>

    for ip in interfaces {
        let rtcp_socket =
            UdpSocket::bind((ip.as_str(), 0)).map_err(|e| IceError::GatheringFailed {
                source: Some(format!("Failed to bind RTCP socket: {}", e)),
            })?;

        let rtcp_addr = rtcp_socket
            .local_addr()
            .map_err(|e| IceError::GatheringFailed {
                source: Some(format!("Failed to get RTCP socket address: {}", e)),
            })?;

        candidates.push((ip.clone(), rtcp_addr.port(), rtcp_socket));
    }

    Ok(candidates)
}

/// Devuelve candidatos de host para ambos componentes
pub fn gather_host_candidates_from_interfaces()
-> Result<Vec<(String, u16, Component, UdpSocket)>, IceError> {
    let mut candidates = Vec::new();

    for (ip, port, socket) in gather_rtp_candidates()? {
        candidates.push((ip, port, Component::RTP, socket));
    }

    for (ip, port, socket) in gather_rtcp_candidates()? {
        candidates.push((ip, port, Component::RTCP, socket));
    }

    Ok(candidates)
}

pub fn gather_reflexive_candidates(
    host_candidates: &mut Vec<Arc<Candidate>>,
    stun_server: SocketAddr,
) {
    let request = create_simple_stun_binding_request();
    let mut reflexive_candidates = Vec::new();
    for candidate in host_candidates.iter() {
        let socket = match candidate.socket() {
            Some(s) => s,
            None => continue,
        };
        if send_stun_request(socket, stun_server, &request).is_err() {
            continue;
        }
        let response_bytes = match receive_stun_response(socket) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        let public_addr = match extract_xor_mapped_address_from_response(&response_bytes) {
            Ok(addr) => addr,
            Err(_) => continue,
        };
        let reflexive_candidate = create_reflexive_candidate(&candidate, public_addr);
        let reflexive = Arc::new(reflexive_candidate);
        reflexive_candidates.push(reflexive);
    }

    host_candidates.extend(reflexive_candidates);
}
