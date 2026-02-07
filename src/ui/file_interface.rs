use eframe::egui;
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::time::Instant;

use crate::sctp::file_transfer_message::UiEvent;

#[derive(Clone, PartialEq, Debug)]
pub enum FileTransferState {
    WaitingAccept,
    Sending,
    Receiving,
    Completed,
    Failed,
    Rejected,
    Canceled,
}

pub struct FileTransferItem {
    pub filename: String,
    pub path: Option<PathBuf>,
    pub size: u64,
    pub bytes_transferred: u64,
    pub stream_id: u16,
    pub state: FileTransferState,
    pub is_incoming: bool,
    pub started_at: Option<Instant>,
    pub response_tx: Option<Sender<UiEvent>>,
}

impl FileTransferItem {
    pub fn new_outgoing(
        path: PathBuf,
        size: u64,
        stream_id: u16,
    ) -> Self {
        let filename = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown")
            .to_string();

        Self {
            filename,
            path: Some(path),
            size,
            bytes_transferred: 0,
            stream_id,
            state: FileTransferState::WaitingAccept,
            is_incoming: false,
            started_at: None,
            response_tx: None,  // AGREGADO
        }
    }

    pub fn new_incoming(
        filename: String,
        size: u64,
        stream_id: u16,
        response_tx: Sender<UiEvent>,
    ) -> Self {
        Self {
            filename,
            path: None,
            size,
            bytes_transferred: 0,
            stream_id,
            state: FileTransferState::WaitingAccept,
            is_incoming: true,
            started_at: None,
            response_tx: Some(response_tx),  // AGREGADO
        }
    }

    pub fn progress_percentage(&self) -> f32 {
        if self.size == 0 {
            return 0.0;
        }
        ((self.bytes_transferred as f64 / self.size as f64) * 100.0) as f32
    }

    pub fn formatted_size(&self) -> String {
        format_bytes(self.size)
    }

    pub fn formatted_transferred(&self) -> String {
        format_bytes(self.bytes_transferred)
    }

    pub fn state_text(&self) -> &str {
        match self.state {
            FileTransferState::WaitingAccept => "Esperando aceptación",
            FileTransferState::Sending => "Enviando",
            FileTransferState::Receiving => "Recibiendo",
            FileTransferState::Completed => "Completado",
            FileTransferState::Failed => "Fallido",
            FileTransferState::Rejected => "Rechazado",
            FileTransferState::Canceled => "Cancelado",
        }
    }

    pub fn state_color(&self) -> egui::Color32 {
        match self.state {
            FileTransferState::WaitingAccept => egui::Color32::YELLOW,
            FileTransferState::Sending | FileTransferState::Receiving => {
                egui::Color32::LIGHT_BLUE
            }
            FileTransferState::Completed => egui::Color32::GREEN,
            FileTransferState::Failed | FileTransferState::Rejected => {
                egui::Color32::RED
            }
            FileTransferState::Canceled => egui::Color32::GRAY,
        }
    }
}

pub struct FileTransferManager {
    pub transfers: Vec<FileTransferItem>,
    pub show_window: bool,
}

impl Default for FileTransferManager {
    fn default() -> Self {
        Self {
            transfers: Vec::new(),
            show_window: false,
        }
    }
}

impl FileTransferManager {
    pub fn add_transfer(&mut self, transfer: FileTransferItem) {
        self.transfers.push(transfer);
        self.show_window = true;
    }

    pub fn update_progress(
        &mut self,
        stream_id: u16,
        bytes_transferred: u64,
    ) {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            eprintln!("📊 [FileTransferManager] Actualizando progreso stream {}: {}/{} bytes ({:.1}%)", 
                     stream_id, bytes_transferred, transfer.size, 
                     (bytes_transferred as f64 / transfer.size as f64) * 100.0);
            transfer.bytes_transferred = bytes_transferred;
            if transfer.started_at.is_none() {
                transfer.started_at = Some(Instant::now());
                if transfer.is_incoming {
                    eprintln!("🔄 [FileTransferManager] Iniciando transferencia incoming, cambiando a Receiving");
                    transfer.state = FileTransferState::Receiving;
                } else {
                    eprintln!("🔄 [FileTransferManager] Iniciando transferencia outgoing, cambiando a Sending");
                    transfer.state = FileTransferState::Sending;
                }
            }
        } else {
            eprintln!("⚠️  [FileTransferManager] No se encontró transfer con stream_id {} para actualizar progreso", stream_id);
        }
    }

    pub fn set_state(&mut self, stream_id: u16, state: FileTransferState) {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            eprintln!("🔄 [FileTransferManager] Cambiando estado de stream {} de {:?} a {:?}", 
                     stream_id, transfer.state, state);
            transfer.state = state;
        } else {
            eprintln!("⚠️  [FileTransferManager] No se encontró transfer con stream_id {}", stream_id);
            eprintln!("   Transfers actuales: {:?}", 
                     self.transfers.iter().map(|t| (t.stream_id, &t.state)).collect::<Vec<_>>());
        }
    }

    pub fn find_by_stream_id(&self, stream_id: u16) -> Option<&FileTransferItem> {
        self.transfers.iter().find(|t| t.stream_id == stream_id)
    }

    pub fn find_by_stream_id_mut(
        &mut self,
        stream_id: u16,
    ) -> Option<&mut FileTransferItem> {
        self.transfers.iter_mut().find(|t| t.stream_id == stream_id)
    }

    // AGREGADO - Método para obtener el response_tx
    pub fn take_response_tx(
        &mut self,
        stream_id: u16,
    ) -> Option<Sender<UiEvent>> {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            transfer.response_tx.take()
        } else {
            None
        }
    }

    pub fn show_ui(&mut self, ctx: &egui::Context) -> Option<FileTransferAction> {
        let mut action = None;
        let mut is_open = self.show_window;

        egui::Window::new("Transferencia de Archivos")
            .open(&mut is_open)
            .fixed_size([600.0, 400.0])   // ← Tamaño fijo
            .resizable(false)              // ← NO redimensionable
            .collapsible(false)            // ← NO colapsable
            .show(ctx, |ui| {
                if self.transfers.is_empty() {
                    ui.vertical_centered(|ui| {
                        ui.add_space(150.0);
                        ui.label("No hay transferencias");
                    });
                } else {
                    action = self.show_transfers_list(ui);
                }
            });

        self.show_window = is_open;
        action
    }

    fn show_transfers_list(&mut self, ui: &mut egui::Ui) -> Option<FileTransferAction> {
        let mut action = None;

        egui::ScrollArea::vertical()
            .auto_shrink([false; 2])  // ← NO encogerse automáticamente
            .show(ui, |ui| {
                for transfer in &self.transfers {
                    ui.group(|ui| {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                ui.label(
                                    egui::RichText::new(&transfer.filename)
                                        .strong()
                                        .size(16.0),
                                );

                                ui.horizontal(|ui| {
                                    ui.label(format!(
                                        "{} / {}",
                                        transfer.formatted_transferred(),
                                        transfer.formatted_size()
                                    ));

                                    ui.label("|");

                                    ui.colored_label(
                                        transfer.state_color(),
                                        transfer.state_text(),
                                    );
                                });

                                if transfer.state == FileTransferState::Sending
                                    || transfer.state == FileTransferState::Receiving
                                {
                                    let progress = transfer.progress_percentage() / 100.0;
                                    let progress_bar = egui::ProgressBar::new(progress)
                                        .show_percentage()
                                        .animate(true);
                                    ui.add(progress_bar);
                                }
                            });

                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if transfer.is_incoming
                                        && transfer.state == FileTransferState::WaitingAccept
                                    {
                                        if ui.button("Aceptar").clicked() {
                                            action = Some(FileTransferAction::Accept(
                                                transfer.stream_id,
                                            ));
                                        }
                                        if ui.button("Rechazar").clicked() {
                                            action = Some(FileTransferAction::Reject(
                                                transfer.stream_id,
                                            ));
                                        }
                                    } else if transfer.state == FileTransferState::Sending
                                        || transfer.state == FileTransferState::Receiving
                                        || transfer.state == FileTransferState::WaitingAccept
                                    {
                                        if ui.button("Cancelar").clicked() {
                                            action = Some(FileTransferAction::Cancel(
                                                transfer.stream_id,
                                            ));
                                        }
                                    }
                                },
                            );
                        });
                    });

                    ui.add_space(8.0);
                }
            });

        action
    }

    pub fn find_by_path(&self, path: &std::path::Path) -> Option<u16> {
        let filename = path.file_name()?.to_str()?;
        
        self.transfers
            .iter()
            .find(|t| t.filename == filename)
            .map(|t| t.stream_id)
    }
}

pub enum FileTransferAction {
    Accept(u16),
    Reject(u16),
    Cancel(u16),
}

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}