/// Módulo auxiliar para inicialización de SCTP
/// 
/// Contiene funciones helper para inicializar el sistema SCTP
/// sin la complejidad de structs y APIs públicas.

use crate::logger::logger::SimpleLogger;
use crate::sctp::file_handler::FileHandler;
use crate::sctp::network::network_loop;
use crate::sctp::reader::reader_thread_main;
use crate::sctp::writer::writer_thread_main;
use crate::sctp::network_protocol::NetworkCommand;
use crate::sctp::file_transfer_message::{FileTransferMessage, UiEvent};
use sctp_proto::{Association, ClientConfig, Endpoint, EndpointConfig};
use crate::config::utils::load_usize_or_default;
use std::net::{UdpSocket, SocketAddr};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

/// Inicializa el sistema completo de SCTP para transferencia de archivos
/// 
/// # Argumentos
/// * `local_addr` - Dirección local donde escuchar (IP:puerto)
/// * `remote_addr` - Dirección del peer remoto (IP:puerto)
/// * `logger` - Logger para debugging
/// 
/// # Retorna
/// Tupla con (file_tx, file_rx) para enviar comandos y recibir eventos
pub fn initialize_sctp(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    logger: &SimpleLogger,
) -> Result<(mpsc::Sender<UiEvent>, mpsc::Receiver<UiEvent>), String> {
    logger.info(&format!(
        "Inicializando SCTP: local={}, remote={}",
        local_addr, remote_addr
    ));
    
    // 1. Crear socket UDP
    let socket = create_udp_socket(local_addr, logger)?;
    
    // 2. Crear Endpoint y Association SCTP
    let (endpoint, association) = create_sctp_components(remote_addr)?;
    
    // 3. Iniciar UDP loop
    let (udp_to_sctp_rx, sctp_to_udp_tx) = start_udp_loop(socket, remote_addr, logger)?;
    
    // 4. Determinar stream ID inicial
    let initial_stream_id = determine_initial_stream_id(local_addr, remote_addr, logger);
    
    // 5. Configurar canales
    let (cmd_tx, cmd_rx, evt_tx, evt_rx, w2r_tx, w2r_rx) = setup_channels();
    
    // 6. Iniciar thread de red
    start_network_thread(
        endpoint,
        association,
        udp_to_sctp_rx,
        sctp_to_udp_tx,
        cmd_rx,
        evt_tx,
        initial_stream_id,
        logger,
    );
    
    // 7. Crear FileHandler
    let file_handler = FileHandler::new(cmd_tx.clone(), evt_rx, w2r_tx.clone(), w2r_rx);
    
    // 8. Crear canales UI unificados
    // Un solo canal para que la UI envíe comandos (será clonado para ambos threads)
    // Un solo canal para que ambos threads envíen eventos a la UI
    let (ui_cmd_tx, ui_cmd_rx) = mpsc::channel::<UiEvent>();
    let (ui_event_tx, ui_event_rx) = mpsc::channel::<UiEvent>();

    // 9. Extraer componentes del FileHandler
    let network_tx = file_handler.network_tx();
    let network_tx_writer = file_handler.network_tx();
    let (w2r_rx_moved, network_rx) = file_handler.take_receivers();

    // 10. Clonar canales para cada thread
    let ui_cmd_rx_reader = ui_cmd_rx;  // Reader toma ownership del receiver
    let ui_cmd_tx_writer = ui_cmd_tx.clone();  // Writer tendrá un sender clone si es necesario

    // Crear un receiver "falso" para writer ya que no procesa comandos de UI directamente
    // (solo procesa CancelFile, pero ese viene del reader via w2r)
    let (_ui_dummy_tx, ui_dummy_rx) = mpsc::channel::<UiEvent>();

    // 11. Iniciar Reader thread
    start_reader_thread(
        network_tx,
        w2r_rx_moved,
        ui_cmd_rx_reader,  // ← Recibe del canal unificado
        ui_event_tx.clone(),  // ← Envía al canal unificado de eventos
        logger,
    );

    // 12. Iniciar Writer thread
    start_writer_thread(
        network_rx,
        w2r_tx,
        network_tx_writer,
        ui_event_tx.clone(),  // ← Envía al mismo canal unificado de eventos
        ui_dummy_rx,  // Writer casi no procesa comandos de UI directamente
        logger,
    );

    logger.info("Sistema SCTP inicializado exitosamente");
    logger.info("Canales: UI envía por ui_cmd_tx, recibe por ui_event_rx");

    Ok((ui_cmd_tx, ui_event_rx)) 
}

/// Crea direcciones SCTP derivadas de direcciones RTP (puerto + 2)
pub fn sctp_addresses_from_rtp(
    rtp_local: SocketAddr,
    rtp_remote: SocketAddr,
) -> (SocketAddr, SocketAddr) {
    let sctp_local = SocketAddr::new(rtp_local.ip(), rtp_local.port() + 2);
    let sctp_remote = SocketAddr::new(rtp_remote.ip(), rtp_remote.port() + 2);
    (sctp_local, sctp_remote)
}

// ============================================================================
// Funciones privadas helper
// ============================================================================

fn create_udp_socket(
    local_addr: SocketAddr,
    logger: &SimpleLogger,
) -> Result<UdpSocket, String> {
    logger.debug(&format!("Creando socket UDP en {}", local_addr));
    
    let socket = UdpSocket::bind(local_addr)
        .map_err(|e| format!("Error creando socket: {}", e))?;
    
    socket.set_nonblocking(true)
        .map_err(|e| format!("Error configurando socket: {}", e))?;
    
    Ok(socket)
}

fn create_sctp_components(
    remote_addr: SocketAddr,
) -> Result<(Endpoint, Association), String> {
    let endpoint_config = Arc::new(EndpointConfig::default());
    let mut endpoint = Endpoint::new(endpoint_config, None);
    
    let (_handle, association) = endpoint
        .connect(ClientConfig::default(), remote_addr)
        .map_err(|e| format!("Error creando association: {:?}", e))?;
    
    Ok((endpoint, association))
}

fn start_udp_loop(
    socket: UdpSocket,
    remote_addr: SocketAddr,
    logger: &SimpleLogger,
) -> Result<(mpsc::Receiver<Vec<u8>>, mpsc::Sender<Vec<u8>>), String> {
    let (udp_to_sctp_tx, udp_to_sctp_rx) = mpsc::channel();
    let (sctp_to_udp_tx, sctp_to_udp_rx) = mpsc::channel();
    
    let logger_clone = logger.clone();
    thread::spawn(move || {
        run_udp_loop(socket, remote_addr, udp_to_sctp_tx, sctp_to_udp_rx, logger_clone);
    });
    
    Ok((udp_to_sctp_rx, sctp_to_udp_tx))
}

fn run_udp_loop(
    socket: UdpSocket,
    remote_addr: SocketAddr,
    udp_to_sctp_tx: mpsc::Sender<Vec<u8>>,
    sctp_to_udp_rx: mpsc::Receiver<Vec<u8>>,
    logger: SimpleLogger,
) {
    let mut buf = vec![0u8; 64 * 1024];
    
    loop {
        match socket.recv_from(&mut buf) {
            Ok((n, _)) => {
                let _ = udp_to_sctp_tx.send(buf[..n].to_vec());
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => {
                logger.error(&format!("Error en recv UDP: {}", e));
                break;
            }
        }
        
        while let Ok(bytes) = sctp_to_udp_rx.try_recv() {
            let _ = socket.send_to(&bytes, remote_addr);
        }
        
        thread::sleep(Duration::from_millis(1));
    }
}

fn determine_initial_stream_id(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    logger: &SimpleLogger,
) -> u16 {
    let use_even_ids = local_addr < remote_addr;
    let initial_stream_id = if use_even_ids { 0 } else { 1 };
    
    logger.debug(&format!(
        "Stream ID inicial: {} ({})",
        initial_stream_id,
        if use_even_ids { "pares" } else { "impares" }
    ));
    
    initial_stream_id
}

fn setup_channels() -> (
    mpsc::SyncSender<NetworkCommand>,
    mpsc::Receiver<NetworkCommand>,
    mpsc::SyncSender<(u16, Vec<u8>)>,
    mpsc::Receiver<(u16, Vec<u8>)>,
    mpsc::Sender<FileTransferMessage>,
    mpsc::Receiver<FileTransferMessage>,
) {
    let max_in_flight = load_usize_or_default("sctp", "max_in_flight_chunks", 8);
    let max_writer = load_usize_or_default("sctp", "max_chunks_writer", 8);
    
    let (cmd_tx, cmd_rx) = mpsc::sync_channel(max_in_flight);
    let (evt_tx, evt_rx) = mpsc::sync_channel(max_writer);
    let (w2r_tx, w2r_rx) = mpsc::channel();
    
    (cmd_tx, cmd_rx, evt_tx, evt_rx, w2r_tx, w2r_rx)
}

fn start_network_thread(
    endpoint: Endpoint,
    association: Association,
    udp_rx: mpsc::Receiver<Vec<u8>>,
    udp_tx: mpsc::Sender<Vec<u8>>,
    cmd_rx: mpsc::Receiver<NetworkCommand>,
    evt_tx: mpsc::SyncSender<(u16, Vec<u8>)>,
    initial_stream_id: u16,
    logger: &SimpleLogger,
) {
    let logger_clone = logger.clone();
    thread::spawn(move || {
        logger_clone.debug("Thread Network SCTP iniciado");
        network_loop(endpoint, association, udp_rx, udp_tx, cmd_rx, evt_tx, initial_stream_id);
        logger_clone.debug("Thread Network SCTP finalizado");
    });
}

fn start_reader_thread(
    network_tx: mpsc::SyncSender<NetworkCommand>,
    w2r_rx: mpsc::Receiver<FileTransferMessage>,
    ui_rx: mpsc::Receiver<UiEvent>,
    ui_tx: mpsc::Sender<UiEvent>,  // ← Este es el unificado
    logger: &SimpleLogger,
) {
    let logger_clone = logger.clone();
    
    thread::spawn(move || {
        logger_clone.debug("Thread Reader SCTP iniciado");
        reader_thread_main(network_tx, w2r_rx, ui_rx, ui_tx);
        logger_clone.debug("Thread Reader SCTP finalizado");
    });
}

fn start_writer_thread(
    network_rx: mpsc::Receiver<(u16, Vec<u8>)>,
    w2r_tx: mpsc::Sender<FileTransferMessage>,
    network_tx: mpsc::SyncSender<NetworkCommand>,
    ui_tx: mpsc::Sender<UiEvent>,  // ← Este es el unificado
    ui_rx: mpsc::Receiver<UiEvent>,
    logger: &SimpleLogger,
) {
    let logger_clone = logger.clone();
    
    thread::spawn(move || {
        logger_clone.debug("Thread Writer SCTP iniciado");
        writer_thread_main(network_rx, w2r_tx, network_tx, ui_tx, ui_rx);
        logger_clone.debug("Thread Writer SCTP finalizado");
    });
}