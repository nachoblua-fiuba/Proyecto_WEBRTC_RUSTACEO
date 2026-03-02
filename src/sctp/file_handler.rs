use crate::sctp::FileTransferMessage;
use crate::sctp::file_transfer_message::NetworkCommand;
use std::sync::mpsc::SyncSender;
use std::sync::mpsc::{Receiver, Sender};

/// Gestiona los canales de comunicación para transferencias de archivos.
pub struct FileHandler {
    /// Canal para enviar comandos a la capa de red (abrir/cerrar streams, escribir datos).
    network_tx: SyncSender<NetworkCommand>,
    /// Canal para recibir paquetes de la capa de red, identificados por stream ID.
    network_rx: Receiver<(u16, Vec<u8>)>,
    /// Canal para enviar mensajes del hilo escritor al hilo lector.
    writer_to_reader_tx: Sender<FileTransferMessage>,
    /// Canal para recibir mensajes del hilo escritor en el hilo lector.
    writer_to_reader_rx: Receiver<FileTransferMessage>,
}

impl FileHandler {
    /// Crea un nuevo `FileHandler` con los canales proporcionados.
    pub fn new(
        network_tx: SyncSender<NetworkCommand>,
        network_rx: Receiver<(u16, Vec<u8>)>,
        writer_to_reader_tx: Sender<FileTransferMessage>,
        writer_to_reader_rx: Receiver<FileTransferMessage>,
    ) -> Self {
        Self {
            network_tx,
            network_rx,
            writer_to_reader_tx,
            writer_to_reader_rx,
        }
    }

    /// Consume el `FileHandler` y devuelve los receptores para ser movidos a sus hilos correspondientes.
    pub fn take_receivers(self) -> (Receiver<FileTransferMessage>, Receiver<(u16, Vec<u8>)>) {
        (self.writer_to_reader_rx, self.network_rx)
    }
    // Devuelve una copia del Sender (se clona automáticamente)
    pub fn network_tx(&self) -> SyncSender<NetworkCommand> {
        self.network_tx.clone()
    }

    // MUEVE el Receiver (solo puede haber uno)
    pub fn network_rx(self) -> Receiver<(u16, Vec<u8>)> {
        self.network_rx
    }

    pub fn writer_to_reader_tx(&self) -> Sender<FileTransferMessage> {
        self.writer_to_reader_tx.clone()
    }

    // MUEVE el Receiver (solo puede haber uno)
    pub fn writer_to_reader_rx(self) -> Receiver<FileTransferMessage> {
        self.writer_to_reader_rx
    }
}
