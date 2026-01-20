use crate::ui::file_logic::{FileTransferState, FileTransferStatus, PendingFileRequest};
use crate::sctp::file_transfer_message::UiEvent;
use eframe::egui;
use std::path::PathBuf;

pub fn show_file_transfer_window(
    ctx: &egui::Context,
    state: &mut FileTransferState,
) {
    if !state.show_transfer_window {
        return;
    }

    egui::Window::new("Transferencia de Archivos")
        .collapsible(false)
        .resizable(true)
        .default_width(600.0)
        .default_height(400.0)
        .show(ctx, |ui| {
            show_transfer_tabs(ui, state);
        });
}

fn show_transfer_tabs(ui: &mut egui::Ui, state: &mut FileTransferState) {
    egui::TopBottomPanel::top("transfer_tabs").show_inside(ui, |ui| {
        ui.horizontal(|ui| {
            ui.selectable_label(true, "Enviando");
            ui.selectable_label(false, "Recibiendo");
            
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Cerrar").clicked() {
                    state.show_transfer_window = false;
                }
            });
        });
        ui.separator();
    });

    egui::CentralPanel::default().show_inside(ui, |ui| {
        show_outgoing_transfers(ui, state);
        ui.separator();
        show_incoming_transfers(ui, state);
        ui.separator();
        show_pending_requests(ui, state);
    });
}

fn show_outgoing_transfers(ui: &mut egui::Ui, state: &FileTransferState) {
    ui.heading("Archivos Enviando");
    ui.add_space(10.0);

    if state.outgoing.is_empty() {
        ui.label("No hay archivos enviándose");
        return;
    }

    egui::ScrollArea::vertical()
        .max_height(150.0)
        .show(ui, |ui| {
            for (path, info) in &state.outgoing {
                ui.group(|ui| {
                    ui.horizontal(|ui| {
                        ui.vertical(|ui| {
                            ui.label(format!(
                                "Archivo: {}",
                                path.file_name()
                                    .and_then(|n| n.to_str())
                                    .unwrap_or("Desconocido")
                            ));
                            
                            match &info.status {
                                FileTransferStatus::WaitingAccept => {
                                    ui.label("Estado: Esperando aceptación...");
                                }
                                FileTransferStatus::Sending {
                                    total_size,
                                    bytes_sent,
                                } => {
                                    let progress = (*bytes_sent as f32) / 
                                                 (*total_size as f32);
                                    ui.label(format!(
                                        "Progreso: {:.1}%",
                                        progress * 100.0
                                    ));
                                    ui.add(
                                        egui::ProgressBar::new(progress)
                                            .show_percentage()
                                    );
                                }
                                FileTransferStatus::Completed => {
                                    ui.colored_label(
                                        egui::Color32::GREEN,
                                        "Estado: Completado ✓"
                                    );
                                }
                                FileTransferStatus::Failed => {
                                    ui.colored_label(
                                        egui::Color32::RED,
                                        "Estado: Fallo ✗"
                                    );
                                }
                                FileTransferStatus::Canceled => {
                                    ui.colored_label(
                                        egui::Color32::YELLOW,
                                        "Estado: Cancelado"
                                    );
                                }
                                FileTransferStatus::Rejected => {
                                    ui.colored_label(
                                        egui::Color32::RED,
                                        "Estado: Rechazado"
                                    );
                                }
                                _ => {}
                            }
                        });
                    });
                });
                ui.add_space(5.0);
            }
        });
}

fn show_incoming_transfers(ui: &mut egui::Ui, state: &FileTransferState) {
    ui.heading("Archivos Recibiendo");
    ui.add_space(10.0);

    if state.incoming.is_empty() {
        ui.label("No hay archivos recibiéndose");
        return;
    }

    egui::ScrollArea::vertical()
        .max_height(150.0)
        .show(ui, |ui| {
            for (_, info) in &state.incoming {
                ui.group(|ui| {
                    ui.horizontal(|ui| {
                        ui.vertical(|ui| {
                            ui.label(format!("Archivo: {}", info.filename));
                            ui.label(format!(
                                "Tamaño: {:.2} MB",
                                info.size as f64 / (1024.0 * 1024.0)
                            ));
                            
                            match &info.status {
                                FileTransferStatus::WaitingAccept => {
                                    ui.label("Estado: Pendiente de aceptación");
                                }
                                FileTransferStatus::Receiving {
                                    total_size,
                                    bytes_received,
                                } => {
                                    let progress = (*bytes_received as f32) / 
                                                 (*total_size as f32);
                                    ui.label(format!(
                                        "Progreso: {:.1}%",
                                        progress * 100.0
                                    ));
                                    ui.add(
                                        egui::ProgressBar::new(progress)
                                            .show_percentage()
                                    );
                                }
                                FileTransferStatus::Completed => {
                                    ui.colored_label(
                                        egui::Color32::GREEN,
                                        "Estado: Completado ✓"
                                    );
                                }
                                FileTransferStatus::Failed => {
                                    ui.colored_label(
                                        egui::Color32::RED,
                                        "Estado: Fallo ✗"
                                    );
                                }
                                FileTransferStatus::Rejected => {
                                    ui.colored_label(
                                        egui::Color32::RED,
                                        "Estado: Rechazado por ti"
                                    );
                                }
                                _ => {}
                            }
                        });
                    });
                });
                ui.add_space(5.0);
            }
        });
}

fn show_pending_requests(
    ui: &mut egui::Ui,
    state: &mut FileTransferState,
) {
    if state.pending_accept.is_empty() {
        return;
    }

    ui.separator();
    ui.heading("Solicitudes Pendientes");
    ui.add_space(10.0);

    let mut actions = Vec::new();

    for (idx, request) in state.pending_accept.iter().enumerate() {
        ui.group(|ui| {
            ui.vertical(|ui| {
                ui.label(format!(
                    "📁 Archivo entrante: {}",
                    request.filename
                ));
                ui.label(format!(
                    "Tamaño: {:.2} MB",
                    request.size as f64 / (1024.0 * 1024.0)
                ));
                
                ui.add_space(10.0);
                
                ui.horizontal(|ui| {
                    if ui.button("✓ Aceptar").clicked() {
                        if let Some(path) = rfd::FileDialog::new()
                            .set_title("Guardar archivo como")
                            .set_file_name(&request.filename)
                            .save_file()
                        {
                            actions.push((idx, Some(path)));
                        }
                    }
                    
                    if ui.button("✗ Rechazar").clicked() {
                        actions.push((idx, None));
                    }
                });
            });
        });
        ui.add_space(5.0);
    }

    for (idx, path_opt) in actions.into_iter().rev() {
        if let Some(req) = state.pending_accept.get(idx) {
            let stream_id = req.stream_id;
            
            if let Some(path) = path_opt {
                let _ = state.accept_file(stream_id, path);
            } else {
                let _ = state.reject_file(stream_id);
            }
        }
    }
}

fn handle_accept_file(request: &PendingFileRequest, path: PathBuf) {
    // Esta función ya no es necesaria, la lógica se movió a show_pending_requests
}

fn handle_reject_file(request: &PendingFileRequest) {
    // Esta función ya no es necesaria, la lógica se movió a show_pending_requests
}