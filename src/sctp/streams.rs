use std::path::PathBuf;
use std::sync::mpsc::{Sender, Receiver};
use crate::sctp::file_transfer_message::SendState;
use std::sync::mpsc;
use std::net::{IpAddr};
use std::net::SocketAddr;
use sctp_proto::{Association, AssociationHandle};

#[derive(Clone)]
pub struct NetworkAddrs {
    pub local_ip: Option<IpAddr>,
    pub remote_addr: SocketAddr,
    pub local_addr: SocketAddr,
}

pub struct AssocState {
    pub handle: AssociationHandle,
    pub assoc: Association,
}

#[derive(Debug)]
pub struct OutgoingStream {
    stream_id: u16,
    path: PathBuf,
    stop_tx: Sender<u8>,
    stop_rx: Option<Receiver<u8>>,
    state: SendState,
}

impl OutgoingStream {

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

    pub fn take_stop_rx(&mut self) -> Option<Receiver<u8>> {
        self.stop_rx.take()
    }

    pub fn stream_id(&self) -> u16 {
        self.stream_id
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    pub fn stop_tx(&self) -> &Sender<u8> {
        &self.stop_tx
    }

    pub fn state(&self) -> &SendState {
        &self.state
    }

    pub fn change_state(&mut self, state: SendState) {
        self.state = state;
    }
}