use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use crate::ice::candidate::Candidate;
use crate::ice::check_list::CheckList;
use crate::ice::component::Component;
use crate::ice::errors::IceError;
use crate::ice::ice_transport::IceTransport;

const CONNECTIVITY_TIMEOUT_MS: u64 = 1500;

pub fn checks_controlled(
    _pairs: &HashMap<String, crate::ice::pair::CandidatePair>,
    local_candidates: &mut HashMap<String, Candidate>,
    remote_candidates: &HashMap<String, Candidate>,
    checklists: &mut HashMap<u8, CheckList>,
) -> Result<Vec<IceTransport>, IceError> {
    let (tx, rx) = mpsc::channel();
    let mut handles = Vec::new();
    for (&component_id, checklist) in checklists.iter() {
        let maybe_local = local_candidates
            .values_mut()
            .find(|c| c.component().index() == checklist.component().index());

        let Some(local) = maybe_local else { continue };

        let Some(socket) = local.take_socket() else {
            continue;
        };

        let tx_clone = tx.clone();

        let handle = thread::spawn(move || {
            let result = listen_for_ping(socket);
            let _ = tx_clone.send((component_id, result));
        });

        handles.push(handle);
    }
    drop(tx);
    let mut transports = Vec::new();
    for (_component_id, result) in rx {
        if let Ok(transport) = result {
            transports.push(transport);
        }
    }
    for handle in handles {
        let _ = handle.join();
    }
    nominate_transports(&transports, local_candidates, remote_candidates, checklists)?;
    Ok(transports)
}

fn listen_for_ping(socket: UdpSocket) -> Result<IceTransport, IceError> {
    let mut buf = [0u8; 64];
    socket
        .set_read_timeout(Some(Duration::from_millis(CONNECTIVITY_TIMEOUT_MS)))
        .ok();

    loop {
        match socket.recv_from(&mut buf) {
            Ok((n, from)) => {
                let msg =
                    std::str::from_utf8(&buf[..n]).map_err(|_| IceError::NominationFailed {
                        candidate_pair: "invalid UTF-8".to_string(),
                        reason: None,
                    })?;
                if let Some(id_str) = msg.strip_prefix("PING:") {
                    let component_id: u8 =
                        id_str.parse().map_err(|_| IceError::NominationFailed {
                            candidate_pair: format!("invalid component id in PING: {}", id_str),
                            reason: None,
                        })?;
                    let _ = socket.send_to(b"PONG", from);
                    let component = Component::from_index(component_id)?;
                    return Ok(IceTransport::new(socket, component, from));
                }
            }
            Err(_) => {
                return Err(IceError::NominationFailed {
                    candidate_pair: "timeout waiting for PING".to_string(),
                    reason: None,
                });
            }
        }
    }
}

fn find_candidate_id(
    candidates: &HashMap<String, Candidate>,
    addr: &SocketAddr,
    side: &str, // "local" o "remote" solo para debug/error
) -> Result<String, IceError> {
    candidates
        .iter()
        .find(|(_, cand)| cand.address() == addr.ip().to_string() && cand.port() == addr.port())
        .map(|(id, _)| id.clone())
        .ok_or_else(|| IceError::NominationFailed {
            candidate_pair: format!("no {side} candidate for {}", addr),
            reason: None,
        })
}

fn nominate_transports(
    transports: &[IceTransport],
    local_candidates: &HashMap<String, Candidate>,
    remote_candidates: &HashMap<String, Candidate>,
    checklists: &mut HashMap<u8, CheckList>,
) -> Result<(), IceError> {
    for transport in transports {
        let local_addr = transport.socket().local_addr()?;
        let remote_addr = *transport.remote_addr();
        let local_id = find_candidate_id(local_candidates, &local_addr, "local")?;
        let remote_id = find_candidate_id(remote_candidates, &remote_addr, "remote")?;
        let pair_id = format!("{local_id}-{remote_id}");
        let comp_id = transport.component().index();
        let checklist = checklists
            .get_mut(&comp_id)
            .ok_or_else(|| IceError::NominationFailed {
                candidate_pair: format!("no checklist for component {}", comp_id),
                reason: None,
            })?;
        checklist.nominate(pair_id);
    }
    Ok(())
}
