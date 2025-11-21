use std::net::{SocketAddr, UdpSocket};

use std::collections::HashMap;

use crate::ice::candidate::Candidate;
use crate::ice::check_list::CheckList;
use crate::ice::component::Component;
use crate::ice::errors::IceError;
use crate::ice::ice_transport::IceTransport;
use crate::ice::pair::CandidatePair;

const CONNECTIVITY_TIMEOUT_MS: u64 = 500;

fn prepare_connectivity_check<'a>(
    local: &'a Candidate,
    remote: &'a Candidate,
) -> Result<(&'a UdpSocket, SocketAddr), IceError> {
    let remote_addr: SocketAddr = format!("{}:{}", remote.ip(), remote.port())
        .parse()
        .map_err(|_| IceError::InvalidCandidate {
            candidate: remote.unique_id(),
            reason: Some("Dirección remota inválida".to_string()),
        })?;

    let local_socket = local.socket_ref().ok_or(IceError::InvalidCandidate {
        candidate: local.unique_id(),
        reason: Some("No hay socket para el candidato local".to_string()),
    })?;

    Ok((local_socket, remote_addr))
}

fn send_ping(socket: &UdpSocket, remote: SocketAddr, component_id: u8) -> Result<(), IceError> {
    socket
        .send_to(format!("PING:{}", component_id).as_bytes(), remote)
        .map_err(|e| IceError::ConnectivityCheckFailed {
            local_candidate: "<local>".to_string(),
            remote_candidate: format!("{}", remote),
            reason: Some(format!("Error enviando PING: {}", e)),
        })?;
    Ok(())
}

fn wait_for_pong(socket: &UdpSocket, remote: SocketAddr, timeout_ms: u64) -> Result<(), IceError> {
    let mut buf = [0u8; 64];
    socket
        .set_read_timeout(Some(std::time::Duration::from_millis(timeout_ms)))
        .ok();

    match socket.recv_from(&mut buf) {
        Ok((n, from)) if from == remote && &buf[..n] == b"PONG" => Ok(()),
        Ok((_, from)) => Err(IceError::ConnectivityCheckFailed {
            local_candidate: "<local>".to_string(),
            remote_candidate: format!("{}", from),
            reason: Some("Recibido mensaje inesperado".to_string()),
        }),
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => Err(IceError::Timeout {
            duration_secs: timeout_ms / 1000,
            context: Some(format!("Timeout esperando PONG de {}", remote)),
        }),
        Err(e) => Err(IceError::ConnectivityCheckFailed {
            local_candidate: "<local>".to_string(),
            remote_candidate: format!("{}", remote),
            reason: Some(format!("Error recibiendo PONG: {}", e)),
        }),
    }
}

/// Obtiene referencias mutables a los candidatos locales y remotos de un CandidatePair
fn get_pair_candidates<'a>(
    pair: &CandidatePair,
    local_candidates: &'a mut HashMap<String, Candidate>,
    remote_candidates: &'a HashMap<String, Candidate>,
) -> Option<(&'a mut Candidate, &'a Candidate)> {
    let local = local_candidates.get_mut(pair.local_id())?;
    let remote = remote_candidates.get(pair.remote_id())?;
    Some((local, remote))
}

/// Nominamos el par y tomamos el socket para crear IceTransport
fn nominate_and_take_socket(
    checklist: &mut CheckList,
    pair_id: &str,
    local: &mut Candidate,
    component: Component,
    remote_addr: SocketAddr,
) -> Result<IceTransport, IceError> {
    checklist.nominate(pair_id.to_string());

    if let Some(socket) = local.take_socket() {
        Ok(IceTransport::new(socket, component, remote_addr))
    } else {
        Err(IceError::ConnectivityCheckFailed {
            local_candidate: local.unique_id(),
            remote_candidate: pair_id.to_string(),
            reason: Some("No se pudo tomar el socket después del check".to_string()),
        })
    }
}

/// Función principal para ejecutar connectivity checks para un componente (Controlling)
pub fn handle_connectivity_controlling(
    _component_id: u8,
    checklist: &mut CheckList,
    pairs: &HashMap<String, CandidatePair>,
    local_candidates: &mut HashMap<String, Candidate>,
    remote_candidates: &HashMap<String, Candidate>,
) -> Result<IceTransport, IceError> {
    while let Some(check_item) = checklist.pop_next() {
        let pair_id = check_item.pair_id();
        let pair = match pairs.get(pair_id) {
            Some(p) => p,
            None => continue,
        };
        let (local, remote) = match get_pair_candidates(pair, local_candidates, remote_candidates) {
            Some(tuple) => tuple,
            None => continue,
        };
        let component_id_new = checklist.component().index();
        let component_new = Component::from_index(component_id_new)?;
        let (local_socket, remote_addr) = prepare_connectivity_check(local, remote)?;
        if send_ping(local_socket, remote_addr, component_id_new).is_err() {
            continue;
        }
        if wait_for_pong(local_socket, remote_addr, CONNECTIVITY_TIMEOUT_MS).is_err() {
            continue;
        }
        return nominate_and_take_socket(checklist, pair_id, local, component_new, remote_addr);
    }
    Err(IceError::NominationFailed {
        candidate_pair: "No valid pair found".to_string(),
        reason: None,
    })
}
