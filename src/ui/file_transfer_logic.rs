use crate::sctp::file_handler::FileHandler;
use crate::sctp::file_transfer_message::UiEvent;
use crate::sctp::network::network_loop;
use crate::sctp::network_protocol::NetworkCommand;
use crate::sctp::reader::reader_thread_main;
use crate::sctp::writer::writer_thread_main;
use crate::sctp::errors::FileHandlerError;
use crate::config::utils::load_usize_or_default;
use sctp_proto::{Association, ClientConfig, Endpoint, EndpointConfig};
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;

pub type UdpRx = mpsc::Receiver<Vec<u8>>;
pub type UdpTx = mpsc::Sender<Vec<u8>>;

#[derive(Clone)]
pub struct SctpManager {
    pub ui_tx_reader: Sender<UiEvent>,
    pub ui_tx_writer: Sender<UiEvent>,
}

impl SctpManager {
    pub fn new() -> (Self, Receiver<UiEvent>, Receiver<UiEvent>) {
        let (ui_tx_reader, ui_rx_reader) = mpsc::channel::<UiEvent>();
        let (ui_tx_writer, ui_rx_writer) = mpsc::channel::<UiEvent>();

        let manager = Self {
            ui_tx_reader: ui_tx_reader.clone(),
            ui_tx_writer: ui_tx_writer.clone(),
        };

        (manager, ui_rx_reader, ui_rx_writer)
    }

    pub fn start_sctp_connection(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<Vec<u8>>,
        udp_tx: Sender<Vec<u8>>,
        ui_rx_reader: Receiver<UiEvent>,
        ui_rx_writer: Receiver<UiEvent>,
        ui_tx_reader_clone: Sender<UiEvent>,
        ui_tx_writer_clone: Sender<UiEvent>,
    ) -> Result<(), FileHandlerError<NetworkCommand>> {
        let file_handler = start_connection(
            local_addr,
            remote_addr,
            udp_rx,
            udp_tx,
        )?;

        let network_tx = file_handler.network_tx();
        let writer_to_reader_tx = file_handler.writer_to_reader_tx();
        let network_tx_writer = file_handler.network_tx();

        let (writer_to_reader_rx, network_rx) = file_handler.take_receivers();

        thread::spawn(move || {
            reader_thread_main(
                network_tx,
                writer_to_reader_rx,
                ui_rx_reader,
                ui_tx_reader_clone,
            );
        });

        thread::spawn(move || {
            writer_thread_main(
                network_rx,
                writer_to_reader_tx,
                network_tx_writer,
                ui_tx_writer_clone,
                ui_rx_writer,
            );
        });

        Ok(())
    }
    
    /// Versión alternativa que crea nuevos canales para la UI
    pub fn start_sctp_with_ui_channels(
        local_addr: SocketAddr,
        remote_addr: SocketAddr,
        udp_rx: Receiver<Vec<u8>>,
        udp_tx: Sender<Vec<u8>>,
    ) -> Result<(Sender<UiEvent>, Receiver<UiEvent>, Sender<UiEvent>, Receiver<UiEvent>), FileHandlerError<NetworkCommand>> {
        let file_handler = start_connection(
            local_addr,
            remote_addr,
            udp_rx,
            udp_tx,
        )?;

        let network_tx = file_handler.network_tx();
        let writer_to_reader_tx = file_handler.writer_to_reader_tx();
        let network_tx_writer = file_handler.network_tx();

        let (writer_to_reader_rx, network_rx) = file_handler.take_receivers();

        // Crear canales UI
        let (ui_tx_to_reader, ui_rx_from_ui_reader) = mpsc::channel::<UiEvent>();
        let (ui_tx_from_reader, ui_rx_to_ui_reader) = mpsc::channel::<UiEvent>();
        
        let (ui_tx_to_writer, ui_rx_from_ui_writer) = mpsc::channel::<UiEvent>();
        let (ui_tx_from_writer, ui_rx_to_ui_writer) = mpsc::channel::<UiEvent>();

        eprintln!("🟡 [SCTP] Spawning reader thread...");
        // Spawn reader thread con panic handler
        thread::spawn(move || {
            use std::panic;
            
            let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                eprintln!("🟡 [READER THREAD] Thread iniciado, entrando en main loop");
                reader_thread_main(
                    network_tx,
                    writer_to_reader_rx,
                    ui_rx_from_ui_reader,
                    ui_tx_from_reader,
                );
            }));
            
            match result {
                Ok(_) => eprintln!("🟡 [READER THREAD] Thread terminado normalmente"),
                Err(e) => eprintln!("🔴 [READER THREAD] PANIC: {:?}", e),
            }
        });

        eprintln!("🟡 [SCTP] Spawning writer thread...");
        // Spawn writer thread con panic handler
        thread::spawn(move || {
            use std::panic;
            
            let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                eprintln!("🟡 [WRITER THREAD] Thread iniciado, entrando en main loop");
                writer_thread_main(
                    network_rx,
                    writer_to_reader_tx,
                    network_tx_writer,
                    ui_tx_from_writer,
                    ui_rx_from_ui_writer,
                );
            }));
            
            match result {
                Ok(_) => eprintln!("🟡 [WRITER THREAD] Thread terminado normalmente"),
                Err(e) => eprintln!("🔴 [WRITER THREAD] PANIC: {:?}", e),
            }
        });
        
        eprintln!("🟢 [SCTP] Threads spawned, retornando canales");

        // Retornar los Senders para comandos y Receivers para eventos
        Ok((
            ui_tx_to_reader,      // Para enviar comandos al reader
            ui_rx_to_ui_reader,   // Para recibir eventos del reader
            ui_tx_to_writer,      // Para enviar comandos al writer
            ui_rx_to_ui_writer,   // Para recibir eventos del writer
        ))
    }
}

fn create_endpoint_and_association(
    remote_addr: SocketAddr,
    is_server: bool,
) -> Result<(Endpoint, Association), FileHandlerError<NetworkCommand>> {
    eprintln!("🟡 [SCTP] Creando endpoint como {}", if is_server { "SERVER" } else { "CLIENT" });
    
    let endpoint_config = Arc::new(EndpointConfig::default());
    let mut endpoint = Endpoint::new(endpoint_config, None);
    
    if is_server {
        eprintln!("🟡 [SCTP] Modo SERVER - esperando conexión entrante de {}", remote_addr);
        // En modo servidor, NO llamamos connect inmediatamente
        // La asociación se creará cuando recibamos el INIT del cliente
        // Por ahora, creamos un endpoint sin asociación establecida
        
        // PROBLEMA: sctp-proto no soporta bien el modo servidor puro
        // Necesitamos usar el modo cliente para ambos pero con timing diferente
        std::thread::sleep(std::time::Duration::from_millis(100));
        
        let (_handle, association) = endpoint
            .connect(ClientConfig::default(), remote_addr)
            .map_err(|e| {
                eprintln!("🔴 [SCTP] Error creando asociación: {:?}", e);
                FileHandlerError::InitializationFailed(format!(
                    "failed to create association: {e:?}"
                ))
            })?;
        
        eprintln!("🟢 [SCTP] Asociación creada exitosamente (servidor)");
        Ok((endpoint, association))
    } else {
        eprintln!("🟡 [SCTP] Modo CLIENT - conectando a {}", remote_addr);
        let (_handle, association) = endpoint
            .connect(ClientConfig::default(), remote_addr)
            .map_err(|e| {
                eprintln!("🔴 [SCTP] Error creando asociación: {:?}", e);
                FileHandlerError::InitializationFailed(format!(
                    "failed to create association: {e:?}"
                ))
            })?;
        
        eprintln!("🟢 [SCTP] Asociación creada exitosamente (cliente)");
        Ok((endpoint, association))
    }
}

fn start_connection(
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    udp_rx: Receiver<Vec<u8>>,
    udp_tx: Sender<Vec<u8>>,
) -> Result<FileHandler, FileHandlerError<NetworkCommand>> {
    let use_even_ids = local_addr < remote_addr;
    let initial_stream_id = if use_even_ids { 0 } else { 1 };
    
    // Determinar si somos servidor o cliente basándose en la comparación de direcciones
    let is_server = local_addr > remote_addr;

    let max_in_flight = load_usize_or_default(
        "sctp",
        "max_in_flight_chunks",
        8,
    );

    let max_writer_chunks = load_usize_or_default(
        "sctp",
        "max_chunks_writer",
        8,
    );

    let (endpoint, association) = create_endpoint_and_association(remote_addr, is_server)?;

    let (cmd_tx, cmd_rx) = mpsc::sync_channel::<NetworkCommand>(max_in_flight);
    let (evt_tx, evt_rx) = mpsc::sync_channel::<(u16, Vec<u8>)>(max_writer_chunks);
    let (writer_to_reader_tx, writer_to_reader_rx) = 
        mpsc::channel::<crate::sctp::file_transfer_message::FileTransferMessage>();

    eprintln!("🟡 [SCTP] Spawning network thread...");
    thread::spawn(move || {
        use std::panic;
        
        let result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            eprintln!("🟡 [NETWORK THREAD] Thread iniciado, entrando en network_loop");
            network_loop(
                endpoint,
                association,
                udp_rx,
                udp_tx,
                cmd_rx,
                evt_tx,
                initial_stream_id,
            );
        }));
        
        match result {
            Ok(_) => eprintln!("🟡 [NETWORK THREAD] Thread terminado normalmente"),
            Err(e) => eprintln!("🔴 [NETWORK THREAD] PANIC: {:?}", e),
        }
    });

    Ok(FileHandler::new(
        cmd_tx,
        evt_rx,
        writer_to_reader_tx,
        writer_to_reader_rx,
    ))
}