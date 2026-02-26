use crate::config::utils::{load_int, load_string};
use crate::peer::peer_logic::Peer;
use crate::rtp_tools::rtcp_stats::RtcpStats;
use crate::sctp::file_transfer_message::UiEvent;
use crate::ui::call_logic::{CallSetup, UserInfo};
use crate::ui::ui_logic;
use crate::ui::update_logic;
use eframe::egui;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;
use crate::ui::file_interface::{FileTransferManager};
use crate::ui::file_transfer_logic::SctpManager;
use std::sync::atomic::Ordering;

#[derive(Default, PartialEq)]
pub enum AppState {
    #[default]
    Login,
    UserList,
    IncomingCall,
    InCall,
    Waiting,
}

/// Estructura principal de la aplicación.
pub struct ChatApp {
    pub state: AppState,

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

    pub incoming_caller_id: Option<u64>,
    pub incoming_caller_name: Option<String>,

    pub incoming_call_receiver: Option<mpsc::Receiver<(u64, String)>>,
    pub call_setup_receiver: Option<mpsc::Receiver<Result<Option<CallSetup>, String>>>,

    pub call_setup: Option<CallSetup>,
    pub remote_texture: Option<egui::TextureHandle>,
    pub local_texture: Option<egui::TextureHandle>,

    pub latest_stats: Option<RtcpStats>,
    pub call_recieved_time: Option<Instant>,

    pub is_muted: bool,

    pub file_transfer_manager: FileTransferManager,
    pub sctp_manager: Option<SctpManager>,
    pub sctp_rx: Option<mpsc::Receiver<UiEvent>>,
}

/// Carga la configuración del servidor
fn load_server() -> String {
    match load_string("ui", "server_ip") {
        Ok(ip) => ip,
        Err(_) => "192.168.1.50".to_string(),
    }
}

/// Carga la configuración del puerto del servidor
fn load_port() -> u16 {
    match load_int("ui", "server_port") {
        Ok(port) => port as u16,
        Err(_) => 9000,
    }
}

impl Default for ChatApp {
    fn default() -> Self {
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
            file_transfer_manager: FileTransferManager::default(),
            sctp_manager: None,
            sctp_rx: None,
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
    /// input de credenciales para login y registro
    fn credentials_input(&mut self, ui: &mut egui::Ui) {
        ui.label("Usuario:");
        ui.text_edit_singleline(&mut self.username);
        ui.add_space(10.0);
        ui.label("Contraseña:");
        ui.add(egui::TextEdit::singleline(&mut self.password).password(true));
    }
    /// retorna mensajes de error o éxito después de intentar login o registro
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

    /// botones para login, registro y navegación entre ambos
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

    /// muestra la pantalla principal con la lista de usuarios y opciones para iniciar llamadas o cerrar sesión
    fn show_user_list_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(20.0);

            ui.horizontal(|ui| {
                ui.heading("Usuarios Conectados");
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

    /// Lista de usuarios con opción de iniciar llamada.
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

    /// Pantalla de espera
    fn show_waiting_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(220.0);
            ui.spinner();
            ui.label("Esperando respuesta...");
        });
    }

    /// pantalla de llamada entrante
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

    /// Muestra panel de estadisticas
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

    /// envia estadisticas
    fn sent_statistics(&self, ui: &mut egui::Ui, stats: &RtcpStats) {
        ui.vertical(|ui| {
            ui.label(egui::RichText::new("Sent").strong());
            ui.label(format!("Packets: {}", stats.packets_sent));
        });
    }

    /// Recibe estadisticas
    fn received_statistics(&self, ui: &mut egui::Ui, stats: &RtcpStats) {
        ui.vertical(|ui| {
            ui.label(egui::RichText::new("Recieved").strong());
            ui.label(format!("Packets: {}", stats.packets_received));
        });
    }

    /// estadisticas de calidad de la llamada (lost, jitter, rtt)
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

    /// muestra la pantalla de llamada con video remoto, local y opciones para colgar, mutear, enviar archivos o ver transferencias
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
                    if ui.button("Enviar archivo").clicked()
                        && let Some(path) = rfd::FileDialog::new()
                            .set_title("Seleccionar archivo")
                            .pick_file()
                    {
                        ui_logic::send_file(self, path);
                    }
                    if ui.button("Ver transferencias").clicked() {
                        self.file_transfer_manager.show_window = true;
                    }
                });
            });
        });
    }

    /// Muestra el video remoto si está disponible, o un mensaje de espera si no lo está.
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

    /// Muestra el video local si está disponible, o un mensaje de espera si no lo está.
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