use eframe::egui;
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::time::Instant;

use crate::sctp::file_transfer_message::UiEvent;

#[derive(Clone, PartialEq, Debug)]
/// Estado de transferencia de un archivo
pub enum FileTransferState {
    WaitingAccept,
    Sending,
    Receiving,
    Completed,
    Failed,
    Rejected,
    Canceled,
}

/// Archivo que se esta enviando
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
    /// Crea un nuevo archivo saliente
    pub fn new_outgoing(path: PathBuf, size: u64, stream_id: u16) -> Self {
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
            response_tx: None,
        }
    }

    /// Crea un nuevo archivo entrante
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
            response_tx: Some(response_tx),
        }
    }

    /// Calcula el procentaje
    pub fn progress_percentage(&self) -> f32 {
        if self.size == 0 {
            return 0.0;
        }
        ((self.bytes_transferred as f64 / self.size as f64) * 100.0) as f32
    }

    /// Retorna el tamano del archivo
    pub fn formatted_size(&self) -> String {
        format_bytes(self.size)
    }

    /// Retorna los bytes transferidos
    pub fn formatted_transferred(&self) -> String {
        format_bytes(self.bytes_transferred)
    }

    /// Retorna la descripcion de estado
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

    /// Retrorna el color del estado
    pub fn state_color(&self) -> egui::Color32 {
        match self.state {
            FileTransferState::WaitingAccept => egui::Color32::YELLOW,
            FileTransferState::Sending | FileTransferState::Receiving => egui::Color32::LIGHT_BLUE,
            FileTransferState::Completed => egui::Color32::GREEN,
            FileTransferState::Failed | FileTransferState::Rejected => egui::Color32::RED,
            FileTransferState::Canceled => egui::Color32::GRAY,
        }
    }
}

#[derive(Default)]
/// Administrador de transferencias
pub struct FileTransferManager {
    pub transfers: Vec<FileTransferItem>,
    pub show_window: bool,
}

impl FileTransferManager {
    /// Agrega transferencia
    pub fn add_transfer(&mut self, transfer: FileTransferItem) {
        self.transfers.push(transfer);
        self.show_window = true;
    }

    /// Actualiza el progreso
    pub fn update_progress(&mut self, stream_id: u16, bytes_transferred: u64) {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            transfer.bytes_transferred = bytes_transferred;
            if transfer.started_at.is_none() {
                transfer.started_at = Some(Instant::now());
                transfer.state = if transfer.is_incoming {
                    FileTransferState::Receiving
                } else {
                    FileTransferState::Sending
                };
            }
        }
    }

    /// Setea el estado de la transferencia
    pub fn set_state(&mut self, stream_id: u16, state: FileTransferState) {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            transfer.state = state;
        }
    }

    /// Busca un stream por su id, retiorna un inmutable
    pub fn find_by_stream_id(&self, stream_id: u16) -> Option<&FileTransferItem> {
        self.transfers.iter().find(|t| t.stream_id == stream_id)
    }

    /// Busca un stream por su id, retiorna un mutable
    pub fn find_by_stream_id_mut(&mut self, stream_id: u16) -> Option<&mut FileTransferItem> {
        self.transfers.iter_mut().find(|t| t.stream_id == stream_id)
    }

    /// Extrae el canal de una transferencia entrante
    pub fn take_response_tx(&mut self, stream_id: u16) -> Option<Sender<UiEvent>> {
        if let Some(transfer) = self.find_by_stream_id_mut(stream_id) {
            transfer.response_tx.take()
        } else {
            None
        }
    }

    /// Muestra la pestana de archivos
    pub fn show_ui(&mut self, ctx: &egui::Context) -> Option<FileTransferAction> {
        let mut action = None;
        let mut is_open = self.show_window;

        egui::Window::new("Transferencia de Archivos")
            .open(&mut is_open)
            .fixed_size([600.0, 400.0])
            .resizable(false)
            .collapsible(false)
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

    /// Muestra la informacion del archivo transferido
    fn show_transfer_info(ui: &mut egui::Ui, transfer: &FileTransferItem) {
        ui.label(egui::RichText::new(&transfer.filename).strong().size(16.0));
        ui.horizontal(|ui| {
            ui.label(format!(
                "{} / {}",
                transfer.formatted_transferred(),
                transfer.formatted_size()
            ));
            ui.label("|");
            ui.colored_label(transfer.state_color(), transfer.state_text());
        });
        if transfer.state == FileTransferState::Sending
            || transfer.state == FileTransferState::Receiving
        {
            let progress = transfer.progress_percentage() / 100.0;
            ui.add(
                egui::ProgressBar::new(progress)
                    .show_percentage()
                    .animate(true),
            );
        }
    }

    /// Muestra los botones para aceptar, rechazar o cancelar el envio de un archivo
    fn show_transfer_buttons(
        ui: &mut egui::Ui,
        transfer: &FileTransferItem,
    ) -> Option<FileTransferAction> {
        let mut action = None;
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if transfer.is_incoming && transfer.state == FileTransferState::WaitingAccept {
                if ui.button("Aceptar").clicked() {
                    action = Some(FileTransferAction::Accept(transfer.stream_id));
                }
                if ui.button("Rechazar").clicked() {
                    action = Some(FileTransferAction::Reject(transfer.stream_id));
                }
            } else if matches!(
                transfer.state,
                FileTransferState::Sending
                    | FileTransferState::Receiving
                    | FileTransferState::WaitingAccept
            ) && ui.button("Cancelar").clicked()
            {
                action = Some(FileTransferAction::Cancel(transfer.stream_id));
            }
        });
        action
    }

    /// Muestra todas las transferencias
    fn show_transfers_list(&mut self, ui: &mut egui::Ui) -> Option<FileTransferAction> {
        let mut action = None;
        egui::ScrollArea::vertical()
            .auto_shrink([false; 2])
            .show(ui, |ui| {
                for transfer in &self.transfers {
                    ui.group(|ui| {
                        ui.horizontal(|ui| {
                            ui.vertical(|ui| {
                                Self::show_transfer_info(ui, transfer);
                            });
                            if let Some(a) = Self::show_transfer_buttons(ui, transfer) {
                                action = Some(a);
                            }
                        });
                    });
                    ui.add_space(8.0);
                }
            });
        action
    }

    /// Busca una transferencia por su path y devuelve el stram id
    pub fn find_by_path(&self, path: &std::path::Path) -> Option<u16> {
        let filename = path.file_name()?.to_str()?;
        self.transfers
            .iter()
            .find(|t| t.filename == filename)
            .map(|t| t.stream_id)
    }
}

/// Accion del usuario para la transferencia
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
