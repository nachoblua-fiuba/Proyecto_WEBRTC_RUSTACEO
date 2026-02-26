use crate::config::utils::load_int;
use crate::ice_stun::checklist::CheckList;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::ice_transport::IceTransport;
use crate::ice_stun::message::IncomingMsg;
use crate::ice_stun::pair::CandidatePair;
use crate::ice_stun::stun_request::StunRequest;
use crate::ice_stun::stun_response::StunResponse;
use crate::logging::logger::SimpleLogger;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

fn parse_stun_request(bytes: &[u8]) -> Result<StunRequest, IceError> {
    let msg_type = u16::from_be_bytes([bytes[0], bytes[1]]);
    let class = ((msg_type & 0x0110) >> 4) | ((msg_type & 0x0100) >> 7);
    if class == 3 {
        return Err(IceError::ConnectivityCheckFailed {
            local_candidate: "".into(),
            remote_candidate: "".into(),
            reason: Some("Received STUN Error Request".into()),
        });
    }
    StunRequest::from_bytes(bytes)
}

fn extract_request_info(req: &StunRequest) -> (u32, bool) {
    let priority = req.priority();
    let use_candidate = req.use_candidate();
    (priority, use_candidate)
}

fn build_stun_binding_response(
    req: &StunRequest,
    mapped_addr: SocketAddr,
    local_ufrag: &str,
    remote_ufrag: &str,
    include_message_integrity: bool,
) -> Result<Vec<u8>, IceError> {
    let mut resp = StunResponse::new(*req.transaction_id());

    resp.set_xor_mapped_address(mapped_addr);

    let username = format!("{}:{}", remote_ufrag, local_ufrag);
    resp.set_username(username);

    if include_message_integrity {
        resp.set_message_integrity();
    }

    resp.to_bytes()
}

fn stun_binding_response(
    bytes: &[u8],
    src: SocketAddr,
    socket: &UdpSocket,
    _password: &str,
    local_ufrag: &str,
    remote_ufrag: &str,
) -> Result<(u32, bool), IceError> {
    let req = parse_stun_request(bytes)?;
    let (priority, use_candidate) = extract_request_info(&req);
    let mapped_addr = socket.local_addr()?;
    let resp_bytes =
        build_stun_binding_response(&req, mapped_addr, local_ufrag, remote_ufrag, false)?;
    socket.send_to(&resp_bytes, src)?;
    Ok((priority, use_candidate))
}

pub fn run_controlled(
    checklists: &mut HashMap<u8, CheckList>,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
) -> Result<Vec<IceTransport>, IceError> {
    let logger = SimpleLogger::new("ICE_CONTROLLED", "server.log");
    logger.info("Iniciando proceso ICE controlled");
    let (tx, rx) = mpsc::channel::<IncomingMsg>();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    let mut sockets = Vec::new();

    for checklist in checklists.values() {
        let mut list_socks = checklist.unique_sockets();
        sockets.append(&mut list_socks);
    }

    logger.info(&format!("Escuchando en {} sockets", sockets.len()));

    for sock in sockets {
        let tx_clone = tx.clone();
        let local_ufrag = local_ufrag.to_string();
        let remote_ufrag = remote_ufrag.to_string();
        let password = password.to_string();
        let stop_clone = Arc::clone(&stop_flag);
        let thread_logger = SimpleLogger::new("ICE_LISTENER", "ice.log");

        let handle = thread::spawn(move || {
            handle_requests(
                sock,
                tx_clone,
                &local_ufrag,
                &remote_ufrag,
                &password,
                stop_clone,
                &thread_logger,
            )
        });
        handles.push(handle);
    }

    let mut transports: Vec<IceTransport> = Vec::new();
    if let Err(e) = handle_incoming_messages(checklists, &rx, &mut transports, &logger) {
        logger.error(&format!("Error en handle_incoming_messages: {}", e));
        return Err(e);
    }

    // Señal para que los hilos terminen
    stop_flag.store(true, Ordering::SeqCst);
    logger.debug("Señal de stop enviada a todos los hilos");

    // Esperar que todos los hilos finalicen
    for handle in handles {
        let _ = handle.join();
    }

    logger.debug("Todos los hilos han finalizado");

    logger.info(&format!(
        "Inicializando DTLS en {} transportes...",
        transports.len()
    ));

    for transport in &mut transports {
        // El peer controlled actúa como SERVIDOR DTLS
        if let Err(e) = transport.init_dtls_with_role(false) {
            logger.error(&format!("Error inicializando DTLS: {}", e));
            return Err(IceError::UnknownState {
                state: format!("DTLS init failed: {}", e),
                context: None,
            });
        }

        logger.info(&format!(
            "DTLS inicializado para componente {:?}",
            transport.component()
        ));
    }

    logger.info("Realizando handshake DTLS...");

    for transport in &mut transports {
        if let Err(e) = transport.connect_dtls() {
            logger.error(&format!("Error en handshake DTLS: {}", e));
            return Err(IceError::UnknownState {
                state: format!("DTLS handshake failed: {}", e),
                context: None,
            });
        }

        logger.info(&format!(
            "Handshake DTLS completado para componente {:?}",
            transport.component()
        ));
    }

    logger.info("Todos los transportes con DTLS establecido");

    Ok(transports)
}

fn handle_incoming_messages(
    checklists: &mut HashMap<u8, CheckList>,
    rx: &mpsc::Receiver<IncomingMsg>,
    transports: &mut Vec<IceTransport>,
    logger: &SimpleLogger,
) -> Result<(), IceError> {
    use std::collections::HashSet;
    let mut components_done: HashSet<u8> = HashSet::new();
    let num_components = checklists.len();

    logger.info(&format!(
        "Esperando nominaciones para {} componentes",
        num_components
    ));

    while components_done.len() < num_components {
        let msg = match rx.recv() {
            Ok(m) => m,
            Err(_) => {
                logger.error("Canal cerrado inesperadamente");
                return Err(IceError::UnknownState {
                    state: "Channel closed unexpectedly".to_string(),
                    context: None,
                });
            }
        };

        logger.debug(&format!(
            "Mensaje recibido de {} con use_candidate={}",
            msg.src(),
            msg.use_candidate()
        ));

        for (&component_id, checklist) in checklists.iter_mut() {
            if components_done.contains(&component_id) {
                continue;
            }

            if let Some(pair) = checklist
                .pairs_mut()
                .iter_mut()
                .find(|p| p.matches_incoming(msg.socket_local(), msg.src(), Some(msg.priority())))
            {
                logger.info(&format!(
                    "Encontrado par coincidente para componente {}",
                    component_id
                ));

                if let Err(e) = nominate_pair(pair, transports, msg.src(), logger) {
                    pair.mark_failed();
                    logger.error(&format!("Error nominando par: {}", e));
                    continue;
                }
                components_done.insert(component_id);
                logger.info(&format!("Componente {} completado", component_id));
                break;
            }
        }
    }

    logger.info("Todos los componentes han sido nominados");
    Ok(())
}

fn nominate_pair(
    pair: &mut CandidatePair,
    transports: &mut Vec<IceTransport>,
    remote_src: SocketAddr,
    logger: &SimpleLogger,
) -> Result<(), IceError> {
    pair.nominate();
    logger.info(&format!("Par {} nominado por remoto", pair.id()));

    let sock = pair.local_socket().ok_or_else(|| {
        let error = IceError::UnknownState {
            state: "CandidatePair has no socket".to_string(),
            context: None,
        };
        logger.error(&format!("Error: {}", error));
        error
    })?;

    // Crear transport con Arc<UdpSocket>
    let transport_logger =
        logger.create_child(&format!("ICE_TRANSPORT_{:?}", pair.local().component()));
    let transport = IceTransport::new(
        Arc::clone(sock),
        pair.local().component(),
        remote_src,
        transport_logger,
    );
    transports.push(transport);

    logger.debug("Transport creado exitosamente");
    Ok(())
}

fn handle_requests(
    socket: Arc<UdpSocket>,
    tx: mpsc::Sender<IncomingMsg>,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
    stop: Arc<AtomicBool>,
    logger: &SimpleLogger,
) {
    let mut buf = [0u8; 1500];
    let local_addr = match socket.local_addr() {
        Ok(addr) => addr,
        Err(e) => {
            logger.error(&format!("Error obteniendo dirección local: {}", e));
            return;
        }
    };

    logger.info(&format!("Escuchando STUN requests en {}", local_addr));

    let timeout = match load_int("ice", "timeout") {
        Ok(v) => v,
        Err(e) => {
            logger.error(&format!("Error cargando timeout: {}", e));
            return;
        }
    };
    let _ = socket.set_read_timeout(Some(Duration::from_secs(timeout)));

    while !stop.load(Ordering::SeqCst) {
        let (len, src) = match socket.recv_from(&mut buf) {
            Ok((len, src)) => (len, src),
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => {
                logger.error(&format!("Error recibiendo datos: {}", e));
                break;
            }
        };

        logger.debug(&format!("Paquete recibido de {} ({} bytes)", src, len));

        let parsed = match stun_binding_response(
            &buf[..len],
            src,
            &socket,
            local_ufrag,
            remote_ufrag,
            password,
        ) {
            Ok(info) => info,
            Err(e) => {
                logger.debug(&format!("STUN binding response falló: {}", e));
                continue;
            }
        };

        let (priority, use_candidate) = parsed;

        if use_candidate {
            logger.info(&format!(
                "use-candidate recibido de {} con prioridad {}",
                src, priority
            ));
            let msg = IncomingMsg::new(local_addr, src, priority, use_candidate);
            if tx.send(msg).is_err() {
                logger.error("Error enviando mensaje al canal");
                break;
            }
        }
    }

    logger.info("Hilo listener finalizado");
}
