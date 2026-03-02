use crate::sctp::file_transfer_message::SendState;
use sctp_proto::{Association, AssociationHandle};
use std::net::IpAddr;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::mpsc::{Receiver, Sender};

/// Direcciones de red utilizadas para configurar el endpoint SCTP.
#[derive(Clone)]
pub struct NetworkAddrs {
    /// IP local usada como origen de los paquetes, si está disponible.
    pub local_ip: Option<IpAddr>,
    /// Dirección del peer remoto.
    pub remote_addr: SocketAddr,
    /// Dirección local del socket UDP.
    pub local_addr: SocketAddr,
}

/// Agrupa el handle y la asociación SCTP activa.
pub struct AssocState {
    /// Handle que identifica la asociación dentro del endpoint.
    pub handle: AssociationHandle,
    /// Estado interno de la asociación SCTP.
    pub assoc: Association,
}

/// Representa un stream SCTP saliente y su estado durante la transferencia.
#[derive(Debug)]
pub struct OutgoingStream {
    /// Identificador del stream SCTP.
    stream_id: u16,
    /// Ruta del archivo que se está transfiriendo.
    path: PathBuf,
    /// Canal para señalizar la cancelación al hilo lector.
    stop_tx: Sender<u8>,
    /// Extremo receptor del canal de cancelación, disponible hasta que
    /// se cede al hilo lector.
    stop_rx: Option<Receiver<u8>>,
    /// Estado actual del stream en el protocolo de transferencia.
    state: SendState,
}

impl OutgoingStream {
    /// Crea un nuevo `OutgoingStream` en estado Opening
    ///
    /// Inicializa el canal de cancelación interno y asocia el stream
    /// al archivo en `path`.
    pub fn new(stream_id: u16, path: PathBuf) -> Self {
        let (stop_tx, stop_rx) = mpsc::channel();

        Self {
            stream_id,
            path,
            stop_tx,
            stop_rx: Some(stop_rx),
            state: SendState::Opening,
        }
    }

    /// Extrae el receptor del canal de cancelación para cederlo al hilo lector.
    ///
    /// Solo puede llamarse una vez; las llamadas posteriores devuelven `None`.
    pub fn take_stop_rx(&mut self) -> Option<Receiver<u8>> {
        self.stop_rx.take()
    }

    /// Devuelve el identificador del stream SCTP.
    pub fn stream_id(&self) -> u16 {
        self.stream_id
    }

    /// Devuelve la ruta del archivo asociado a esta transferencia.
    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    /// Devuelve el emisor del canal de cancelación para señalizar al hilo lector.
    pub fn stop_tx(&self) -> &Sender<u8> {
        &self.stop_tx
    }

    /// Devuelve el estado actual del stream.
    pub fn state(&self) -> &SendState {
        &self.state
    }

    /// Actualiza el estado del stream.
    pub fn change_state(&mut self, state: SendState) {
        self.state = state;
    }
}
