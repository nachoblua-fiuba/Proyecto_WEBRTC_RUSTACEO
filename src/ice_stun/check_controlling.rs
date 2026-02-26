use crate::config::utils::load_int;
use crate::ice_stun::checklist::CheckList;
use crate::ice_stun::component::Component;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::ice_transport::IceTransport;
use crate::ice_stun::pair::CandidatePair;
use crate::ice_stun::stun_request::StunRequest;
use crate::ice_stun::stun_response::StunResponse;
use crate::logging::logger::SimpleLogger;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::Arc;
use std::time::Duration;

pub struct Credentials<'a> {
    pub local_ufrag: &'a str,
    pub remote_ufrag: &'a str,
    pub password: &'a str,
}

pub fn build_stun_binding_request(
    local_ufrag: &str,
    remote_ufrag: &str,
    local_priority: u32,
    use_candidate: bool,
    controlling: bool,
) -> Vec<u8> {
    let transaction_id = rand::random::<[u8; 12]>();

    let req = StunRequest::new_binding_request(
        transaction_id,
        local_ufrag.to_string(),
        remote_ufrag.to_string(),
        local_priority,
        use_candidate,
        controlling,
    );
    req.to_bytes()
}

fn receive_and_parse_stun_response(
    socket: &UdpSocket,
    timeout: Duration,
) -> Result<Vec<u8>, IceError> {
    socket
        .set_read_timeout(Some(timeout))
        .map_err(|e| IceError::Timeout {
            duration_secs: timeout.as_secs(),
            context: Some(format!("set_read_timeout failed: {}", e)),
        })?;

    let mut buf = [0u8; 1500];
    let (n, _addr) = match socket.recv_from(&mut buf) {
        Ok(pair) => pair,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
            return Err(IceError::Timeout {
                duration_secs: timeout.as_secs(),
                context: Some("Waiting STUN response".into()),
            });
        }
        Err(e) => {
            return Err(IceError::ConnectivityCheckFailed {
                local_candidate: "".into(),
                remote_candidate: "".into(),
                reason: Some(format!("recv_from failed: {}", e)),
            });
        }
    };

    Ok(buf[..n].to_vec())
}

fn parse_stun_response(bytes: &[u8]) -> Result<StunResponse, IceError> {
    check_stun_error_response(bytes)?;
    StunResponse::from_bytes(bytes)
        .map_err(|e| IceError::ParseError(format!("Invalid STUN response: {}", e)))
}

fn check_stun_error_response(bytes: &[u8]) -> Result<(), IceError> {
    if bytes.len() < 20 {
        return Err(IceError::ParseError("STUN message too short".into()));
    }

    let msg_type = u16::from_be_bytes([bytes[0], bytes[1]]);
    let class = ((msg_type & 0x0110) >> 4) | ((msg_type & 0x0100) >> 7);

    if class == 3 {
        return Err(IceError::ConnectivityCheckFailed {
            local_candidate: "".into(),
            remote_candidate: "".into(),
            reason: Some("Received STUN Error Response".into()),
        });
    }

    Ok(())
}

fn resolve_nominated_remote_addr(
    resp: &StunResponse,
    remote_fallback: SocketAddr,
    _use_candidate: bool,
) -> Result<SocketAddr, IceError> {
    if let Some(addr) = resp.xor_mapped_address() {
        return Ok(*addr);
    }
    Ok(remote_fallback)
}

pub fn stun_binding_request(
    socket: &UdpSocket,
    remote: SocketAddr,
    use_candidate: bool,
    controlling: bool,
    timeout: Duration,
    credentials: Credentials,
    local_priority: u32,
) -> Result<SocketAddr, IceError> {
    let logger = SimpleLogger::new("STUN_Binding", "ice.log");

    let req_bytes = build_stun_binding_request(
        credentials.local_ufrag,
        credentials.remote_ufrag,
        local_priority,
        use_candidate,
        controlling,
    );

    socket.send_to(&req_bytes, remote).map_err(|e| {
        logger.error(&format!(
            "Error al enviar solicitud STUN a {}: {}",
            remote, e
        ));
        IceError::ConnectivityCheckFailed {
            local_candidate: "".into(),
            remote_candidate: "".into(),
            reason: Some(format!("send_to failed: {}", e)),
        }
    })?;

    let resp_bytes = receive_and_parse_stun_response(socket, timeout).map_err(|e| {
        logger.error(&format!(
            "Error al recibir respuesta STUN de {}: {}",
            remote, e
        ));
        e
    })?;

    let resp = parse_stun_response(&resp_bytes).map_err(|e| {
        logger.error(&format!(
            "Error al analizar respuesta STUN de {}: {}",
            remote, e
        ));
        e
    })?;

    let remote_addr = resolve_nominated_remote_addr(&resp, remote, use_candidate).map_err(|e| {
        logger.error(&format!(
            "Error al resolver dirección nominada de {}: {}",
            remote, e
        ));
        e
    })?;

    logger.debug(&format!("Enlace STUN exitoso con {}", remote_addr));
    Ok(remote_addr)
}

pub fn run_controlling(
    checklists: &mut HashMap<u8, CheckList>,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
) -> Result<Vec<IceTransport>, IceError> {
    let logger = SimpleLogger::new("ICE_CONTROLLING", "ice.log");
    logger.info("Iniciando proceso ICE controlling");
    let mut transports = Vec::new();
    let mut component_ids: Vec<u8> = checklists.keys().copied().collect();
    component_ids.sort_unstable();

    for component_id in component_ids {
        let checklist = checklists.get_mut(&component_id).unwrap();
        logger.debug(&format!("Procesando componente {}", component_id));

        match process_component(component_id, checklist, local_ufrag, remote_ufrag, password) {
            Ok(t) => transports.push(t),
            Err(e) => {
                logger.error(&format!("Error en componente {}: {}", component_id, e));
                return Err(e);
            }
        }
    }

    logger.info(&format!(
        "Inicializando DTLS en {} transportes...",
        transports.len()
    ));

    for transport in &mut transports {
        // El peer controlling actúa como CLIENTE DTLS
        if let Err(e) = transport.init_dtls_with_role(true) {
            logger.error(&format!("Error inicializando DTLS: {}", e));
            return Err(IceError::UnknownState {
                state: format!("DTLS init failed: {}", e),
                context: None,
            });
        }

        logger.debug(&format!(
            "DTLS inicializado para componente {:?}",
            transport.component()
        ));
    }

    // Realizar handshake DTLS
    logger.info("Realizando handshake DTLS...");

    for transport in &mut transports {
        if let Err(e) = transport.connect_dtls() {
            logger.error(&format!("Error en handshake DTLS: {}", e));
            return Err(IceError::UnknownState {
                state: format!("DTLS handshake failed: {}", e),
                context: None,
            });
        }

        logger.debug(&format!(
            "✓ Handshake DTLS completado para componente {:?}",
            transport.component()
        ));
    }

    logger.info("✓ Todos los transportes con DTLS establecido");

    Ok(transports)
}

fn process_component(
    component_id: u8,
    checklist: &mut CheckList,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
) -> Result<IceTransport, IceError> {
    let logger = SimpleLogger::new(&format!("ICE_Component_{}", component_id), "ice.log");

    for i in 0..checklist.pairs().len() {
        let pid = checklist.pairs()[i].id();
        checklist.mark_pending(pid);

        let transport = {
            let pair = &mut checklist.pairs_mut()[i];
            let local_priority = pair.local_candidate_priority();

            try_pair_nomination(
                pair,
                component_id,
                local_ufrag,
                remote_ufrag,
                password,
                local_priority,
            )?
        };

        match transport {
            Some(t) => {
                logger.debug(&format!("Par {} nominado exitosamente", pid));
                return Ok(t);
            }
            None => {
                logger.debug(&format!("Par {} falló", pid));
                checklist.mark_failed(pid);
            }
        }
    }

    let error_msg = format!(
        "No se nominó ningún par válido para el componente {}",
        component_id
    );
    logger.error(&error_msg);
    Err(IceError::NominationFailed {
        candidate_pair: format!("component {}", component_id),
        reason: Some(error_msg),
    })
}

fn try_pair_nomination(
    pair: &mut CandidatePair,
    component_id: u8,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
    local_priority: u32,
) -> Result<Option<IceTransport>, IceError> {
    let sock_ref = match pair.local_socket() {
        Some(s) => Arc::clone(s),
        None => return Ok(None),
    };

    let remote = pair.remote_addr();

    if !perform_connectivity_checks(
        &sock_ref,
        remote,
        pair,
        local_ufrag,
        remote_ufrag,
        password,
        local_priority,
    )? {
        return Ok(None);
    }

    let creds = Credentials {
        local_ufrag,
        remote_ufrag,
        password,
    };
    let transport = perform_nomination(
        &sock_ref,
        pair,
        remote,
        component_id,
        creds,
        local_priority,
    )?;

    Ok(Some(transport))
}

fn perform_connectivity_checks(
    sock_ref: &Arc<UdpSocket>,
    remote: SocketAddr,
    pair: &mut CandidatePair,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
    local_priority: u32,
) -> Result<bool, IceError> {
    let logger = SimpleLogger::new("ICE_Connectivity", "ice.log");
    let mut attempt = 0;
    let max_retries = load_int("ice", "max_retries")?;

    logger.debug(&format!(
        "Iniciando verificaciones de conectividad con {} (intentos máximos: {})",
        remote, max_retries
    ));

    while attempt < max_retries {
        let rto = compute_rto(attempt);

        sock_ref
            .set_read_timeout(Some(rto))
            .map_err(|e| IceError::Timeout {
                duration_secs: rto.as_secs(),
                context: Some(format!("set_read_timeout failed: {}", e)),
            })?;

        let creds = Credentials {
            local_ufrag,
            remote_ufrag,
            password,
        };
        match stun_binding_request(
            sock_ref,
            remote,
            false,
            true,
            rto,
            creds,
            local_priority,
        ) {
            Ok(_) => {
                logger.debug(&format!(
                    "Verificación de conectividad exitosa en intento {} con {}",
                    attempt + 1,
                    remote
                ));
                pair.mark_succeeded();
                return Ok(true);
            }
            Err(e) => {
                logger.debug(&format!(
                    "Verificación de conectividad fallida en intento {} con {}: {}",
                    attempt + 1,
                    remote,
                    e
                ));
                attempt += 1;
            }
        }
    }

    logger.warn(&format!(
        "Todas las verificaciones de conectividad fallaron para {}",
        remote
    ));
    pair.mark_failed();
    Ok(false)
}

fn perform_nomination(
    sock_ref: &Arc<UdpSocket>,
    pair: &mut CandidatePair,
    remote: SocketAddr,
    component_id: u8,
    creds: Credentials,
    local_priority: u32,
) -> Result<IceTransport, IceError> {
    let logger = SimpleLogger::new("ICE_Nomination", "ice.log");

    let component = Component::from_index(component_id).map_err(|_| {
        logger.error(&format!("Índice de componente inválido: {}", component_id));
        IceError::InvalidComponentIndex(component_id)
    })?;

    let rto = compute_rto(0);

    logger.debug(&format!(
        "Realizando nominación para componente {:?} con {}",
        component, remote
    ));

    stun_binding_request(
        sock_ref,
        remote,
        true, 
        true,
        rto,
        creds,
        local_priority,
    )
    .map_err(|e| {
        logger.error(&format!("Nominación fallida para par {}: {}", pair.id(), e));
        pair.mark_failed();
        IceError::NominationFailed {
            candidate_pair: format!("pair {}", pair.id()),
            reason: Some("STUN nomination failed".into()),
        }
    })?;

    pair.nominate();
    logger.debug(&format!("Par {} nominado exitosamente", pair.id()));

    // Crear transport con Arc<UdpSocket>
    let transport_logger = SimpleLogger::new(&format!("ICE_TRANSPORT_{:?}", component), "ice.log");
    Ok(IceTransport::new(
        Arc::clone(sock_ref),
        component,
        remote,
        transport_logger,
    ))
}

fn compute_rto(attempt: u64) -> Duration {
    let base_rto_ms = match load_int("ice", "base_rto_ms") {
        Ok(v) => v,
        Err(e) => {
            let logger = SimpleLogger::new("ICE_RTO", "ice.log");
            logger.error(&format!("Error cargando base_rto_ms: {}", e));
            return Duration::ZERO;
        }
    };
    let rto_ms = base_rto_ms.saturating_mul(1 << attempt);
    Duration::from_millis(rto_ms as u64)
}
