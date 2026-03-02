use crate::config::utils::load_u8_or_default;
use crate::sctp::errors::FileHandlerError;
use std::{path::PathBuf, sync::mpsc::Sender};

/// Comandos enviados al hilo de red para controlar streams SCTP.
#[derive(Debug)]
pub enum NetworkCommand {
    /// Solicita abrir un nuevo stream SCTP.
    ///
    /// El resultado, que contiene el stream ID asignado o un error,
    /// se envía de vuelta a través de `response_tx`.
    OpenStream {
        response_tx: Sender<Result<u16, FileHandlerError<()>>>,
    },

    /// Escribe datos en un stream SCTP existente.
    WriteStream {
        stream_id: u16,
        data: Vec<u8>,
    },

    /// Cierra un stream SCTP específico.
    CloseStream {
        stream_id: u16,
    },

    /// Cierra toda la asociación SCTP.
    Shutdown,
}

/// Mensajes internos intercambiados en el hilo de transferencias
pub enum FileTransferMessage {
    /// Metadatos del archivo a transferir.
    Metadata {
        filename: String,
        size: u64,
    },
    /// Fragmento de datos del archivo.
    Chunk {
        sequence: u64,
        data: Vec<u8>,
    },
    /// El receptor aceptó la transferencia.
    Accept {
        stream_id: u16,
    },
    /// El receptor rechazó la transferencia.
    Reject {
        stream_id: u16,
    },
    /// La transferencia fue cancelada.
    Cancel {
        stream_id: u16,
    },
    /// Confirmación DCEP recibida para el stream.
    DeepAck {
        stream_id: u16,
    },
    /// El lector terminó de preparar todos los chunks y está listo para enviar.
    ChunksReady {
        stream_id: u16,
    },
}

/// Eventos generados por el hilo de transferencias hacia la interfaz de usuario,
/// y comandos enviados desde la UI hacia el hilo de transferencias.
#[derive(Debug)]
pub enum UiEvent {
    /// Una transferencia saliente comenzó correctamente.
    TransferStarted {
        path: PathBuf,
        stream_id: u16,
    },
    /// Una transferencia falló (envío o recepción).
    TransferFailed {
        path: PathBuf,
    },
    /// Una transferencia fue cancelada por alguna de las partes.
    TransferCanceled {
        stream_id: u16,
    },
    /// Una transferencia saliente completó con éxito.
    TransferCompleted {
        path: PathBuf,
        stream_id: u16,
    },

    ///Una transferencia falla mientras está enviando
    TransferSendingFailed {
        stream_id: u16,
    },

    /// La UI solicita enviar un archivo.
    SendFile {
        path: PathBuf,
    },
    /// La UI solicita cancelar una transferencia en curso.
    CancelFile {
        stream_id: u16,
    },
    /// El peer rechazó una transferencia saliente.
    TransferRejected {
        stream_id: u16,
    },
    /// Se recibió una solicitud de transferencia entrante del peer.
    TransferReceived {
        file_name: String,
        size: usize,
        stream_id: u16,
        response_tx: Sender<UiEvent>,
    },
    /// La UI aceptó una transferencia entrante.
    TransferAccepted {
        path: PathBuf,
    },
    /// La UI rechazó una transferencia entrante (variante para el hilo escritor).
    TransferRejectedWriter,
    /// Progreso de una transferencia saliente en curso.
    TransferSending {
        path: PathBuf,
        stream_id: u16,
        total_size: u64,
        bytes_sent: u64,
    },
    /// La transferencia saliente está esperando que el peer la acepte.
    TransferWaitingAccept {
        /// Ruta del archivo en espera de confirmación.
        stream_id: u16,
    },
}

/// Identificadores de tipo de mensaje para el protocolo de transferencia de archivos.
#[derive(Clone)]
pub struct FileMessageTypes {
    /// Tipo de mensaje para metadatos del archivo.
    pub metadata: u8,
    /// Tipo de mensaje para fragmentos de datos.
    pub chunk: u8,
    /// Tipo de mensaje de aceptación de transferencia.
    pub accept: u8,
    /// Tipo de mensaje de rechazo de transferencia.
    pub reject: u8,
    /// Tipo de mensaje de cancelación de transferencia.
    pub cancel: u8,
    /// Tipo de mensaje que indica que todos los chunks están listos.
    pub ready: u8,
}

impl FileMessageTypes {
    /// Carga los tipos de mensaje desde la configuración en la sección `[sctp]`.
    pub fn load() -> Self {
        Self {
            metadata: load_u8_or_default("sctp", "file_message_type_metadata", 0x10),
            chunk: load_u8_or_default("sctp", "file_message_type_chunk", 0x11),
            accept: load_u8_or_default("sctp", "file_message_type_accept", 0x12),
            reject: load_u8_or_default("sctp", "file_message_type_reject", 0x13),
            cancel: load_u8_or_default("sctp", "file_message_type_cancel", 0x14),
            ready: load_u8_or_default("sctp", "file_message_type_ready", 0x15),
        }
    }
}

/// Estado de un stream saliente durante el proceso de apertura y transferencia.
#[derive(Debug)]
pub enum SendState {
    /// Se solicitó apertura del stream SCTP, esperando respuesta.
    Opening,
    /// El stream fue abierto, se envió el mensaje DCEP OPEN y se espera el ACK.
    WaitingDcepAck,
    /// Se enviaron los metadatos del archivo, esperando que el peer acepte.
    WaitingAccept,
    /// El peer aceptó; el hilo lector está transmitiendo los chunks.
    Sending,
    /// La transferencia fue cancelada.
    Cancelled,
}