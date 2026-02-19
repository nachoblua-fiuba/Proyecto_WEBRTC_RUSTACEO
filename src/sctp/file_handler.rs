use std::sync::mpsc::{Sender, Receiver};
use crate::sctp::file_transfer_message::{NetworkCommand};
use std::sync::{mpsc::SyncSender};
use crate::sctp::FileTransferMessage;

pub struct FileHandler {
    // Sender se clona, no necesita Arc
    network_tx: SyncSender<NetworkCommand>,
    // Receiver NO se puede compartir, debe moverse a un solo hilo
    network_rx: Receiver<(u16, Vec<u8>)>,
    writer_to_reader_tx: Sender<FileTransferMessage>,
    writer_to_reader_rx: Receiver<FileTransferMessage>,
}

impl FileHandler {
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

    pub fn take_receivers(self) -> (
        Receiver<FileTransferMessage>,
        Receiver<(u16, Vec<u8>)>
    ) {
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