// channel.rs

use crate::ice::candidate::Candidate;
use crate::ice::errors::IceError;
use crate::ice::pair::CandidatePair;
use std::sync::mpsc::{self, Receiver, Sender};

/// Enum de mensajes internos de ICE
#[derive(Debug)]
pub enum IceMessage {
    NewCandidate(Candidate),
    ConnectivityCheckResult(CandidatePair, bool),
    Nomination(CandidatePair),
    Shutdown,
    CandidatePairsCreated,
}

/// Canal interno seguro para comunicación entre hilos de ICE
pub struct IceChannel {
    sender: Sender<IceMessage>,
    receiver: Receiver<IceMessage>,
}

impl IceChannel {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        IceChannel { sender, receiver }
    }

    /// Envía un mensaje; propaga errores como IceError
    pub fn send(&self, msg: IceMessage) -> Result<(), IceError> {
        self.sender.send(msg).map_err(IceError::from)
    }

    /// Recibe un mensaje bloqueante; propaga errores como IceError
    pub fn recv(&self) -> Result<IceMessage, IceError> {
        self.receiver.recv().map_err(IceError::from)
    }

    /// Intenta recibir un mensaje no bloqueante; propaga errores como IceError
    pub fn try_recv(&self) -> Result<IceMessage, IceError> {
        self.receiver.try_recv().map_err(IceError::from)
    }
}
