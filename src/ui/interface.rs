use crate::config::utils::{load_int, load_string};
use crate::peer::peer_logic::Peer;
use crate::rtp::rtcp_stats::RtcpStats;
use crate::sctp::file_transfer_message::UiEvent;
use crate::ui::audio_logic::{AudioDeviceInfo, get_input_devices, get_output_devices};
use crate::ui::call_logic::{CallSetup, UserInfo};
use crate::ui::ui_logic;
use crate::ui::update_logic;
use eframe::egui;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;
use crate::ui::file_interface::{FileTransferManager};
use crate::ui::file_transfer_logic::SctpManager;
use std::sync::atomic::Ordering;
use crate::media_capture_n_encoding::audio_manager::AudioManager;

#[derive(Default, PartialEq)]
pub enum AppState {
    #[default]
    Login,
    UserList,
    IncomingCall,
    InCall,
    Waiting,
}

pub struct ChatApp {
    // Estado actual
    pub state: AppState,

    // Login/Register
    pub server_ip: String,
    pub server_port: u16,
    pub username: String,
    pub password: String,
    pub error_message: Option<String>,
    pub success_message: Option<String>,
    pub show_register: bool,

    pub peer: Option<Arc<Mutex<Peer>>>,
    pub user_id: Option<u64>,

    pub users: Vec<UserInfo>,
    pub last_user_refresh: Instant,

    // Llamada entrante
    pub incoming_caller_id: Option<u64>,
    pub incoming_caller_name: Option<String>,

    pub incoming_call_receiver: Option<mpsc::Receiver<(u64, String)>>,
    pub call_setup_receiver: Option<mpsc::Receiver<Result<Option<CallSetup>, String>>>,

    // Llamada activa
    pub call_setup: Option<CallSetup>,
    pub remote_texture: Option<egui::TextureHandle>,
    pub local_texture: Option<egui::TextureHandle>,

    pub latest_stats: Option<RtcpStats>,
    pub call_recieved_time: Option<Instant>,

    pub is_muted: bool,

    //indices devices
    pub available_input_names: Vec<AudioDeviceInfo>,
    pub available_output_names: Vec<AudioDeviceInfo>,
    pub selected_input_index: Option<usize>,
    pub selected_output_index: Option<usize>,

    //Archivos
    pub file_transfer_manager: FileTransferManager,
    pub sctp_manager: Option<SctpManager>,
    pub sctp_rx_reader: Option<mpsc::Receiver<UiEvent>>,
    pub sctp_rx_writer: Option<mpsc::Receiver<UiEvent>>,
}

fn load_server() -> String {
    match load_string("ui", "server_ip") {
        Ok(ip) => ip,
        Err(_) => "192.168.1.50".to_string(),
    }
}

fn load_port() -> u16 {
    match load_int("ui", "server_port") {
        Ok(port) => port as u16,
        Err(_) => 9000,
    }
}

impl Default for ChatApp {
    fn default() -> Self {
        let available_input_names = get_input_devices();
        let available_output_names = get_output_devices();
        Self {
            state: AppState::Login,
            server_ip: load_server(),
            server_port: load_port(),
            username: String::new(),
            password: String::new(),
            error_message: None,
            success_message: None,
            show_register: false,
            peer: None,
            user_id: None,
            users: Vec::new(),
            last_user_refresh: Instant::now(),
            incoming_caller_id: None,
            incoming_caller_name: None,
            incoming_call_receiver: None,
            call_setup_receiver: None,
            call_setup: None,
            remote_texture: None,
            local_texture: None,
            latest_stats: None,
            call_recieved_time: None,
            is_muted: false,
            available_input_names,
            available_output_names,
            selected_input_index: None,
            selected_output_index: None,
            file_transfer_manager: FileTransferManager::default(),
            sctp_manager: None,
            sctp_rx_reader: None,
            sctp_rx_writer: None,
        }
    }
}

impl eframe::App for ChatApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        update_logic::handle_call_timeout(self);
        update_logic::setup_call(self);
        update_logic::receive_call(self);
        update_logic::handle_frame_update(self, ctx);
        update_logic::refresh_users(self);
        update_logic::handle_file_transfer_events(self);
        if let Some(action) = self.file_transfer_manager.show_ui(ctx) {
            update_logic::handle_file_transfer_action(self, action);
        }

        ctx.request_repaint();

        egui::CentralPanel::default().show(ctx, |ui| match self.state {
            AppState::Login => self.show_login_screen(ui),
            AppState::UserList => self.show_user_list_screen(ui),
            AppState::IncomingCall => self.show_incoming_call_screen(ui),
            AppState::InCall => self.show_call_screen(ui),
            AppState::Waiting => self.show_waiting_screen(ui),
        });
    }
}

impl ChatApp {
    fn show_login_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(80.0);

            ui.heading(if self.show_register {
                "Registro"
            } else {
                "Iniciar Sesión"
            });
            ui.add_space(30.0);

            self.credentials_input(ui);

            ui.add_space(20.0);

            self.return_messages(ui);

            self.buttons(ui);
        });
    }

    fn credentials_input(&mut self, ui: &mut egui::Ui) {
        ui.label("Usuario:");
        ui.text_edit_singleline(&mut self.username);
        ui.add_space(10.0);
        ui.label("Contraseña:");
        ui.add(egui::TextEdit::singleline(&mut self.password).password(true));
    }

    fn return_messages(&mut self, ui: &mut egui::Ui) {
        if let Some(error) = &self.error_message {
            ui.colored_label(egui::Color32::RED, error);
            ui.add_space(10.0);
        }

        if let Some(success) = &self.success_message {
            ui.colored_label(egui::Color32::GREEN, success);
            ui.add_space(10.0);
        }
    }

    fn buttons(&mut self, ui: &mut egui::Ui) {
        if self.show_register {
            if ui.button("Registrar").clicked() {
                ui_logic::handle_register(self);
            }
            ui.add_space(10.0);
            if ui.button("Volver a Login").clicked() {
                self.show_register = false;
                self.error_message = None;
                self.success_message = None;
            }
        } else {
            if ui.button("Iniciar Sesión").clicked() {
                ui_logic::handle_login(self);
            }
            ui.add_space(10.0);
            if ui.button("Crear cuenta nueva").clicked() {
                self.show_register = true;
                self.error_message = None;
                self.success_message = None;
            }
        }
    }

    fn show_user_list_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(20.0);

            ui.horizontal(|ui| {
                ui.heading("Usuarios Conectados");
                ui.add_space(20.0);
                
                // Menú desplegable para dispositivo de entrada
                ui.label("Micrófono:");
                    egui::ComboBox::from_id_salt("input_device")
                        .selected_text(
                            self.selected_input_index
                                .and_then(|cpal_idx| self.available_input_names.iter().find(|d| d.cpal_index == cpal_idx))
                                .or_else(|| self.available_input_names.first())
                                .map(|info| info.display_name.as_str())
                                .unwrap_or("Sin dispositivos")
                        )
                        .show_ui(ui, |ui| {
                            // Listar todos los dispositivos
                            for (_id, device_info) in self.available_input_names.iter().enumerate() {
                                ui.selectable_value(
                                    &mut self.selected_input_index, 
                                    Some(device_info.cpal_index), 
                                    format!("{}: {}", device_info.cpal_index, device_info.display_name)
                                );
                            }
                        });
                    
                    ui.add_space(10.0);
                    
                    // Menú desplegable para dispositivo de salida
                    ui.label("Altavoces:");
                    egui::ComboBox::from_id_salt("output_device")
                        .selected_text(
                            self.selected_output_index
                                .and_then(|cpal_idx| self.available_output_names.iter().find(|d| d.cpal_index == cpal_idx))
                                .or_else(|| self.available_output_names.first())
                                .map(|info| info.display_name.as_str())
                                .unwrap_or("Sin dispositivos")
                        )
                        .show_ui(ui, |ui| {
                            // Listar todos los dispositivos
                            for (_id, device_info) in self.available_output_names.iter().enumerate() {
                                ui.selectable_value(
                                    &mut self.selected_output_index, 
                                    Some(device_info.cpal_index), 
                                    format!("{}: {}", device_info.cpal_index, device_info.display_name)
                                );
                            }
                        });
                
                ui.add_space(5.0);
                
                // Botón para refrescar lista de dispositivos
                if ui.button("🔄").on_hover_text("Refrescar dispositivos de audio").clicked() {
                    self.available_input_names = get_input_devices();
                    self.available_output_names = get_output_devices();
                }
                
                ui.add_space(20.0);
                if ui.button("Cerrar Sesion").clicked() {
                    ui_logic::logout(self);
                }
            });

            ui.add_space(20.0);
            ui.separator();
            ui.add_space(10.0);

            if self.users.is_empty() {
                ui.label("No hay otros usuarios conectados");
            } else {
                self.user_list_scroll_area(ui);
            }
        });
    }

    fn user_list_scroll_area(&mut self, ui: &mut egui::Ui) {
        egui::ScrollArea::vertical().show(ui, |ui| {
            for user in &self.users.clone() {
                ui.group(|ui| {
                    ui.horizontal(|ui| {
                        ui.set_min_width(600.0);

                        ui.vertical(|ui| {
                            ui.label(user.name.to_string());
                            ui.label(format!("Estado: {}", user.status));
                        });

                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            let enabled = user.status == "connected";
                            if ui
                                .add_enabled(enabled, egui::Button::new("Llamar"))
                                .clicked()
                            {
                                ui_logic::initiate_call(self, user.id);
                            }
                        });
                    });
                });
                ui.add_space(5.0);
            }
        });
    }

    fn show_waiting_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(220.0);
            ui.spinner();
            ui.label("Esperando respuesta...");
        });
    }

    fn show_incoming_call_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(100.0);

            ui.heading("Llamada Entrante");
            ui.add_space(30.0);

            if let Some(name) = &self.incoming_caller_name {
                ui.label(format!("De: {}", name));
            }

            ui.add_space(40.0);

            if ui.button("Aceptar").clicked() {
                ui_logic::accept_incoming_call(self);
            }

            ui.add_space(20.0);

            if ui.button("Rechazar").clicked() {
                ui_logic::reject_incoming_call(self);
            }
        });
    }

    fn show_stats_panel(&self, ui: &mut egui::Ui) {
        if let Some(ref stats) = self.latest_stats {
            egui::Frame::group(ui.style())
                .fill(egui::Color32::from_rgb(30, 30, 40))
                .show(ui, |ui| {
                    ui.set_width(300.0);
                    ui.horizontal(|ui| {
                        self.sent_statistics(ui, stats);
                        ui.separator();
                        self.received_statistics(ui, stats);
                        ui.separator();
                        self.quality_statistics(ui, stats);
                    });
                });
        }
    }

    fn sent_statistics(&self, ui: &mut egui::Ui, stats: &RtcpStats) {
        ui.vertical(|ui| {
            ui.label(egui::RichText::new("Sent").strong());
            ui.label(format!("Packets: {}", stats.packets_sent));
        });
    }

    fn received_statistics(&self, ui: &mut egui::Ui, stats: &RtcpStats) {
        ui.vertical(|ui| {
            ui.label(egui::RichText::new("Recieved").strong());
            ui.label(format!("Packets: {}", stats.packets_received));
        });
    }

    fn quality_statistics(&self, ui: &mut egui::Ui, stats: &RtcpStats) {
        ui.vertical(|ui| {
            ui.label(egui::RichText::new("Quality").strong());
            ui.label(format!("Lost: {}", stats.packets_lost));
            ui.label(format!("Jitter: {:.2} ms", stats.jitter_ms));
            if let Some(rtt) = stats.rtt_ms {
                ui.label(format!("RTT: {:.1} ms", rtt));
            }
        });
    }

    fn show_call_screen(&mut self, ui: &mut egui::Ui) {
        egui::ScrollArea::vertical().show(ui, |ui| {
            ui.vertical_centered(|ui| {
                self.show_stats_panel(ui);

                self.remote_video(ui);

                ui.add_space(10.0);

                self.local_video(ui);

                ui.add_space(10.0);

                ui.horizontal(|ui| {
                    if ui.button("Colgar").clicked() {
                        ui_logic::end_call(self);
                    }
                    if let Some(ref call_setup) = self.call_setup {
                        let is_muted = call_setup.is_muted.load(Ordering::Relaxed);
                        let mute_text = if is_muted { "Unmute" } else { "Mute" };
                        
                        if ui.button(mute_text).clicked() {
                            // Invertir el estado
                            call_setup.is_muted.store(!is_muted, Ordering::Relaxed);
                            // Actualizar también el campo local
                            self.is_muted = !is_muted;
                        }
                    }
                    if ui.button("Enviar archivo").clicked() {
                        if let Some(path) = rfd::FileDialog::new()
                            .set_title("Seleccionar archivo")
                            .pick_file()
                        {
                            ui_logic::send_file(self, path);
                        }
                    }
                    if ui.button("Ver transferencias").clicked() {
                        self.file_transfer_manager.show_window = true;
                    }
                });
            });
        });
    }

    fn remote_video(&mut self, ui: &mut egui::Ui) {
        ui.group(|ui| {
            ui.set_max_size(egui::vec2(750.0, 400.0));
            if let Some(texture) = &self.remote_texture {
                ui.add(egui::Image::new(texture).fit_to_exact_size(egui::vec2(750.0, 500.0)));
            } else {
                ui.vertical_centered(|ui| {
                    ui.add_space(220.0);
                    ui.spinner();
                    ui.label("Esperando video remoto...");
                });
            }
        });
    }

    fn local_video(&mut self, ui: &mut egui::Ui) {
        ui.group(|ui| {
            ui.set_max_size(egui::vec2(300.0, 200.0));
            if let Some(texture) = &self.local_texture {
                ui.add(egui::Image::new(texture).fit_to_exact_size(egui::vec2(300.0, 200.0)));
            } else {
                ui.vertical_centered(|ui| {
                    ui.add_space(80.0);
                    ui.spinner();
                    ui.label("Esperando video local...");
                });
            }
        });
    }
}