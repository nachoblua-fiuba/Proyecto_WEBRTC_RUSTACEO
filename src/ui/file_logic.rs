use crate::sctp::file_transfer_message::UiEvent;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc::Sender;

#[derive(Clone)]
pub enum FileTransferStatus {
    WaitingAccept,
    Sending { total_size: u64, bytes_sent: u64 },
    Receiving { total_size: usize, bytes_received: usize },
    Completed,
    Failed,
    Canceled,
    Rejected,
}

#[derive(Clone)]
pub struct FileTransferInfo {
    pub path: PathBuf,
    pub stream_id: Option<u16>,
    pub status: FileTransferStatus,
}

pub struct FileTransferState {
    pub outgoing: HashMap<PathBuf, FileTransferInfo>,
    pub incoming: HashMap<u16, IncomingFileInfo>,
    pub show_transfer_window: bool,
    pub pending_accept: Vec<PendingFileRequest>,
    response_channels: HashMap<u16, Sender<UiEvent>>,
}

#[derive(Clone)]
pub struct IncomingFileInfo {
    pub filename: String,
    pub size: usize,
    pub stream_id: u16,
    pub status: FileTransferStatus,
}

#[derive(Clone)]
pub struct PendingFileRequest {
    pub filename: String,
    pub size: usize,
    pub stream_id: u16,
}

impl Default for FileTransferState {
    fn default() -> Self {
        Self {
            outgoing: HashMap::new(),
            incoming: HashMap::new(),
            show_transfer_window: false,
            pending_accept: Vec::new(),
            response_channels: HashMap::new(),
        }
    }
}

impl FileTransferState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn accept_file(
        &mut self,
        stream_id: u16,
        save_path: PathBuf,
    ) -> Result<(), String> {
        if let Some(response_tx) = self.response_channels.get(&stream_id) {
            response_tx.send(UiEvent::TransferAccepted {
                path: save_path.clone(),
            }).map_err(|e| format!("Error enviando aceptación: {}", e))?;
            
            self.pending_accept.retain(|req| req.stream_id != stream_id);
            
            if let Some(info) = self.incoming.get_mut(&stream_id) {
                info.status = FileTransferStatus::Receiving {
                    total_size: info.size,
                    bytes_received: 0,
                };
            }
            
            // Remover el canal una vez usado
            self.response_channels.remove(&stream_id);
            
            Ok(())
        } else {
            Err("No response channel found for this transfer".to_string())
        }
    }
    
    pub fn reject_file(&mut self, stream_id: u16) -> Result<(), String> {
        if let Some(response_tx) = self.response_channels.get(&stream_id) {
            response_tx.send(UiEvent::TransferRejectedWriter)
                .map_err(|e| format!("Error enviando rechazo: {}", e))?;
            
            self.pending_accept.retain(|req| req.stream_id != stream_id);
            
            if let Some(info) = self.incoming.get_mut(&stream_id) {
                info.status = FileTransferStatus::Rejected;
            }
            
            // Remover el canal una vez usado
            self.response_channels.remove(&stream_id);
            
            Ok(())
        } else {
            Err("No response channel found for this transfer".to_string())
        }
    }

    pub fn handle_ui_event(&mut self, event: UiEvent) {
        match event {
            UiEvent::TransferStarted { path, stream_id } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.stream_id = Some(stream_id);
                    info.status = FileTransferStatus::WaitingAccept;
                }
            }
            
            UiEvent::TransferWaitingAccept { path } => {
                self.outgoing.insert(
                    path.clone(),
                    FileTransferInfo {
                        path,
                        stream_id: None,
                        status: FileTransferStatus::WaitingAccept,
                    },
                );
            }

            UiEvent::TransferSending {
                path,
                stream_id,
                total_size,
                bytes_sent,
            } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.stream_id = Some(stream_id);
                    info.status = FileTransferStatus::Sending {
                        total_size,
                        bytes_sent,
                    };
                }
            }

            UiEvent::TransferCompleted { path } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.status = FileTransferStatus::Completed;
                }
                
                for (_, info) in self.incoming.iter_mut() {
                    if info.filename == path.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("")
                    {
                        info.status = FileTransferStatus::Completed;
                        break;
                    }
                }
            }

            UiEvent::TransferFailed { path } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.status = FileTransferStatus::Failed;
                }
            }

            UiEvent::TransferCanceled { path } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.status = FileTransferStatus::Canceled;
                }
            }

            UiEvent::TransferRejected { path } => {
                if let Some(info) = self.outgoing.get_mut(&path) {
                    info.status = FileTransferStatus::Rejected;
                }
            }

            UiEvent::TransferReceived {
                file_name,
                size,
                stream_id,
                response_tx,
            } => {

                self.response_channels.insert(stream_id, response_tx);

                self.pending_accept.push(PendingFileRequest {
                    filename: file_name.clone(),
                    size,
                    stream_id,
                });
                
                self.incoming.insert(
                    stream_id,
                    IncomingFileInfo {
                        filename: file_name,
                        size,
                        stream_id,
                        status: FileTransferStatus::WaitingAccept,
                    },
                );
                
                self.show_transfer_window = true;
            }

            UiEvent::TransferAccepted { path } => {
                for (_, info) in self.incoming.iter_mut() {
                    if info.filename == path.display().to_string() {
                        info.status = FileTransferStatus::Receiving {
                            total_size: info.size,
                            bytes_received: 0,
                        };
                        break;
                    }
                }
            }

            _ => {}
        }
    }

    pub fn has_pending_requests(&self) -> bool {
        !self.pending_accept.is_empty()
    }
}