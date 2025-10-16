use crate::ice::errors::IceError;
use std::net::{SocketAddr, UdpSocket};
use crate::ice::component::Component;

/// Devuelve la IP principal de salida IPv4 del sistema
pub fn primary_ipv4() -> Option<String> {
    if let Ok(socket) = UdpSocket::bind("0.0.0.0:0") {
        if socket.connect("8.8.8.8:80").is_ok() {
            if let Ok(local_addr) = socket.local_addr() {
                if let SocketAddr::V4(addr_v4) = local_addr {
                    return Some(addr_v4.ip().to_string());
                }
            }
        }
    }
    None
}

/// Devuelve la IP principal de salida IPv6 del sistema
pub fn primary_ipv6() -> Option<String> {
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

    if let Some(ipv6) = primary_ipv6() {
        if !interfaces.contains(&ipv6) {
            interfaces.push(ipv6);
        }
    }

    interfaces
}

/// Devuelve (ip, puerto, socket) para cada IP local y cada componente (RTP, RTCP)
pub fn gather_host_candidates_from_interfaces() -> Result<Vec<(String, u16, Component, UdpSocket)>, IceError> {
    let mut candidates = Vec::new();
    let interfaces = local_interfaces(); // Vec<String>

    for ip in interfaces {
        // RTP
        match UdpSocket::bind((ip.as_str(), 0)) {
            Ok(rtp_socket) => {
                match rtp_socket.local_addr() {
                    Ok(rtp_addr) => {
                        candidates.push((ip.clone(), rtp_addr.port(), Component::RTP, rtp_socket));
                    }
                    Err(e) => {
                        return Err(IceError::GatheringFailed {
                            source: Some(format!("Failed to get RTP socket address: {}", e)),
                        });
                    }
                }
            }
            Err(e) => {
                return Err(IceError::GatheringFailed {
                    source: Some(format!("Failed to bind RTP socket: {}", e)),
                });
            }
        }

        // RTCP
        match UdpSocket::bind((ip.as_str(), 0)) {
            Ok(rtcp_socket) => {
                match rtcp_socket.local_addr() {
                    Ok(rtcp_addr) => {
                        candidates.push((ip, rtcp_addr.port(), Component::RTCP, rtcp_socket));
                    }
                    Err(e) => {
                        return Err(IceError::GatheringFailed {
                            source: Some(format!("Failed to get RTCP socket address: {}", e)),
                        });
                    }
                }
            }
            Err(e) => {
                return Err(IceError::GatheringFailed {
                    source: Some(format!("Failed to bind RTCP socket: {}", e)),
                });
            }
        }
    }

    Ok(candidates)
}
