use crate::ui::call_logic::{self, UserInfo, CallSetup};
use crate::peer::peer::Peer;
use eframe::egui;
use std::sync::{Arc, Mutex, mpsc};
use std::sync::mpsc::TryRecvError;
use std::thread;
use std::time::{Duration, Instant};
use crate::peer::authenticator::ProcessedEvent;
use crate::rtp::rtcp::RtcpStats;

#[derive(Default, PartialEq)]
enum AppState {
    #[default]
    Login,
    UserList,
    IncomingCall,
    InCall,
    Waiting,
}

pub struct ChatApp {
    // Estado actual
    state: AppState,
    
    // Login/Register
    server_ip: String,
    server_port: u16,
    username: String,
    password: String,
    error_message: Option<String>,
    show_register: bool,

    peer: Option<Arc<Mutex<Peer>>>,
    user_id: Option<u64>,
    
    users: Vec<UserInfo>,
    last_user_refresh: Instant,
    
    // Llamada entrante
    incoming_caller_id: Option<u64>,
    incoming_caller_name: Option<String>,

    incoming_call_receiver: Option<mpsc::Receiver<(u64, String)>>,
    call_setup_receiver: Option<mpsc::Receiver<Result<Option<CallSetup>, String>>>,
    
    // Llamada activa
    call_setup: Option<CallSetup>,
    remote_texture: Option<egui::TextureHandle>,
    local_texture: Option<egui::TextureHandle>,

    latest_stats: Option<RtcpStats>,
    call_recieved_time: Option<Instant>,

}

impl Default for ChatApp {
    fn default() -> Self {
        Self {
            state: AppState::Login,
            server_ip: "192.168.1.50".to_string(),
            server_port: 9000,
            username: "Mateo".to_string(),//String::new(),
            password: "1234".to_string(),//String::new(),
            error_message: None,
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
        }
    }
}

impl eframe::App for ChatApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {

        if let Some(init_time) = self.call_recieved_time {
            println!("Contador: {:?}", init_time.elapsed());
            if init_time.elapsed() > Duration::from_secs(18){
                println!("Se acabo el tiempo");
                if let (Some(peer), Some(caller_id)) = (&self.peer, self.incoming_caller_id) {
                    let mut peer_lock = peer.lock().unwrap();
                    let _result = call_logic::reject_call(&mut *peer_lock, caller_id);
                }
                self.incoming_caller_id = None;
                self.incoming_caller_name = None;
                self.incoming_call_receiver = None;
                self.call_recieved_time = None;
                self.state = AppState::UserList;
            }
        }
        // ✅ Primero chequear los channels (nuevo código que falta)
        if let Some(receiver) = &self.call_setup_receiver {
            match receiver.try_recv() {
                Ok(Ok(Some(setup))) => {  // ← Agregado Some() aquí
                    self.call_setup = Some(setup);
                    self.call_setup_receiver = None;
                    self.state = AppState::InCall;  // ← Cambiar a InCall aquí
                }
                Ok(Ok(None)) => {  // ← Nuevo caso para cuando no hay transports
                    println!("[UI] Llamada no establecida - peer remoto rechazó o no hay transports");
                    
                    // Limpiar estado del peer
                    if let Some(peer) = &self.peer {
                        let peer_clone = Arc::clone(peer);
                        thread::spawn(move || {
                            if let Ok(mut peer_lock) = peer_clone.lock() {
                                let _ = call_logic::hangup(&mut *peer_lock);
                            }
                        });
                    }
                    
                    self.state = AppState::UserList;
                    self.call_setup_receiver = None;
                }
                Ok(Err(e)) => {
                    eprintln!("[UI] Error en llamada: {}", e);
                    self.state = AppState::UserList;
                    self.call_setup_receiver = None;
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.state = AppState::UserList;
                    self.call_setup_receiver = None;
                }
            }
        }
        
        // Chequear llamadas entrantes
        if let Some(receiver) = &self.incoming_call_receiver {
            match receiver.try_recv() {
                Ok((caller_id, caller_name)) => {
                    self.incoming_caller_id = Some(caller_id);
                    self.incoming_caller_name = Some(caller_name);
                    self.state = AppState::IncomingCall;
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    self.incoming_call_receiver = None;
                }
            }
        }
        
        // ✅ CAMBIO: Chequear estado ANTES de tomar prestado call_setup
        if self.state == AppState::InCall {
            if let Some(setup) = self.call_setup.take() {
                self.update_video_frames(ctx, &setup);
                self.call_setup = Some(setup);
            }
        }
        
        // Refrescar lista de usuarios periódicamente
        if self.state == AppState::UserList 
            && self.last_user_refresh.elapsed() > Duration::from_secs(2) 
        {
            self.refresh_users();
            self.last_user_refresh = Instant::now();
        }
        
        ctx.request_repaint();
        
        // Renderizar UI según el estado
        egui::CentralPanel::default().show(ctx, |ui| {
            match self.state {
                AppState::Login => self.show_login_screen(ui),
                AppState::UserList => self.show_user_list_screen(ui),
                AppState::IncomingCall => self.show_incoming_call_screen(ui),
                AppState::InCall => self.show_call_screen(ui),
                AppState::Waiting => self.show_waiting_screen(ui),
            }
        });
    }

}

impl ChatApp {

    fn show_login_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(80.0);
            
            ui.heading(if self.show_register { "Registro" } else { "Iniciar Sesión" });
            ui.add_space(30.0);
            
            // Servidor
            ui.horizontal(|ui| {
                ui.label("Servidor IP:");
                ui.text_edit_singleline(&mut self.server_ip);
            });
            
            ui.add_space(20.0);
            
            // Credenciales
            ui.horizontal(|ui| {
                ui.label("Usuario:");
                ui.text_edit_singleline(&mut self.username);
            });
            ui.horizontal(|ui| {
                ui.label("Contraseña:");
                ui.add(egui::TextEdit::singleline(&mut self.password).password(true));
            });
            
            ui.add_space(20.0);
            
            // Mensajes de error
            if let Some(error) = &self.error_message {
                ui.colored_label(egui::Color32::RED, error);
                ui.add_space(10.0);
            }
            
            // Botones
            if self.show_register {
                if ui.button("Registrar").clicked() {
                    self.handle_register();
                }
                ui.add_space(10.0);
                if ui.button("Volver a Login").clicked() {
                    self.show_register = false;
                    self.error_message = None;
                }
            } else {
                if ui.button("Iniciar Sesión").clicked() {
                    self.handle_login();
                }
                ui.add_space(10.0);
                if ui.button("Crear cuenta nueva").clicked() {
                    self.show_register = true;
                    self.error_message = None;
                }
            }
        });
    }
    
    fn handle_login(&mut self) {
         match call_logic::login(&self.server_ip, self.server_port, &self.username, &self.password) {
            Ok((peer, user_id)) => {
                println!("[UI] Login exitoso: user_id={}", user_id);
                
                let peer_arc = Arc::new(Mutex::new(peer));
                
                println!("Llega a los self");
                self.peer = Some(peer_arc);
                self.user_id = Some(user_id);
                self.state = AppState::UserList;
                self.error_message = None;
                self.refresh_users();
            }
            
            Err(e) => {
                self.error_message = Some(format!("Error: {:?}", e));
            }
        }
    }
    
    fn handle_register(&mut self) {
        match call_logic::register(&self.server_ip, self.server_port, &self.username, &self.password) {
            Ok(_) => {
                println!("[UI] Registro exitoso");
                self.error_message = Some("✅ Registro exitoso. Ahora puedes iniciar sesión.".to_string());
                self.show_register = false;
            }
            Err(e) => {
                self.error_message = Some(format!("Error: {:?}", e));
            }
        }
    }
    
    fn show_user_list_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(20.0);
            
            ui.horizontal(|ui| {
                ui.heading("Usuarios Conectados");
                ui.add_space(20.0);
                if ui.button("Cerrar Sesion").clicked() {
                    self.logout();
                }
            });
            
            ui.add_space(20.0);
            ui.separator();
            ui.add_space(10.0);
            
            if self.users.is_empty() {
                ui.label("No hay otros usuarios conectados");
            } else {
                egui::ScrollArea::vertical().show(ui, |ui| {
                    for user in &self.users.clone() {
                        ui.group(|ui| {
                            ui.horizontal(|ui| {
                                ui.set_min_width(600.0);
                                
                                // Nombre y estado
                                ui.vertical(|ui| {
                                    ui.label(format!("👤 {}", user.name));
                                    ui.label(format!("Estado: {}", user.status));
                                });
                                
                                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                                    let enabled = user.status == "connected";
                                    if ui.add_enabled(enabled, egui::Button::new("📞 Llamar")).clicked() {
                                        self.initiate_call(user.id);
                                    }
                                });
                            });
                        });
                        ui.add_space(5.0);
                    }
                });
            }
        });
    }
    
    fn refresh_users(&mut self) {
    if let Some(peer) = &self.peer {
        let event_opt = {
            let mut peer_lock = peer.lock().unwrap();
            let _ = call_logic::get_users(&mut peer_lock);
            peer_lock.get_event_user_call()
        }; 

        if let Ok(Some(event)) = event_opt {
            match event {
                ProcessedEvent::Users(u) => {
                    let mut users_vec: Vec<UserInfo> = u.into_iter()
                        .into_iter()
                        .map(|(id, (name, status))| UserInfo { id, name, status })
                        .filter(|u| Some(u.id) != self.user_id)  // Filtrar usuario local
                        .collect();
                    
                    users_vec.sort_by(|a, b| {
                        // Definir prioridad de estados
                        let priority_a = match a.status.as_str() {
                            "connected" => 0,
                            "busy" => 1,
                            "disconnected" => 2,
                            _ => 3,
                        };
                        
                        let priority_b = match b.status.as_str() {
                            "connected" => 0,
                            "busy" => 1,
                            "disconnected" => 2,
                            _ => 3,
                        };
                        
                        // Primero comparar por prioridad de estado
                        match priority_a.cmp(&priority_b) {
                            std::cmp::Ordering::Equal => a.id.cmp(&b.id),  // Si mismo estado, ordenar por ID
                            other => other,
                        }
                    });

                    self.users = users_vec;
                }
                ProcessedEvent::Call(id, username) => {
                    self.handle_incoming_call(id, username);
                }
            }
        }
    }
}

    fn handle_incoming_call(&mut self, caller_id: u64, username: String) {
        self.call_recieved_time = Some(Instant::now());
        println!("Tomo llamada {:?}", self.call_recieved_time);
        self.incoming_caller_id = Some(caller_id);
        self.incoming_caller_name = Some(username);
        self.state = AppState::IncomingCall;
    }
        
    fn initiate_call(&mut self, callee_id: u64) {
        if let Some(peer) = &self.peer {
            println!("[UI] Iniciando llamada a user_id={}", callee_id);
            
            let (tx, rx) = mpsc::channel();
            let peer_clone = Arc::clone(peer);
            
            thread::spawn(move || {
                let mut peer_lock = peer_clone.lock().unwrap();
                let result = call_logic::initiate_call(&mut *peer_lock, callee_id);
                let _ = tx.send(result);
            });
            
            self.call_setup_receiver = Some(rx);
            self.state = AppState::Waiting;
        }
    }

    fn show_waiting_screen(&mut self, ui: &mut egui::Ui){
        ui.vertical_centered(|ui| {
            ui.add_space(220.0);
            ui.spinner();
            ui.label("Esperando video remoto...");
        });
    }
    
    fn logout(&mut self) {
        if let Some(peer) = &self.peer {
            let mut peer_lock = peer.lock().unwrap();
            let _ = call_logic::hangup(&mut *peer_lock);
        }
        
        // Reset completo
        *self = Self::default();
    }
        
    fn show_incoming_call_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.add_space(100.0);
            
            ui.heading("📞 Llamada Entrante");
            ui.add_space(30.0);
            
            if let Some(name) = &self.incoming_caller_name {
                ui.label(format!("De: {}", name));
            }
            
            ui.add_space(40.0);
            
            ui.horizontal(|ui| {
                if ui.button("✅ Aceptar").clicked() {
                    self.accept_incoming_call();
                }
                
                ui.add_space(20.0);
                
                if ui.button("❌ Rechazar").clicked() {
                    self.reject_incoming_call();
                }
            });
        });
    }
    
    fn accept_incoming_call(&mut self) {
        if let (Some(peer), Some(caller_id)) = (&self.peer, self.incoming_caller_id) {
            println!("[UI] Aceptando llamada de ID: {}", caller_id);
            
            let (tx, rx) = mpsc::channel();
            let peer_clone = Arc::clone(peer);
            
            thread::spawn(move || {
                let mut peer_lock = peer_clone.lock().unwrap();
                let result = call_logic::accept_call(&mut *peer_lock, caller_id);
                let _ = tx.send(result);
            });
            
            self.call_setup_receiver = Some(rx);
        }
        
        // ✅ Limpiar datos de llamada entrante
        self.incoming_caller_id = None;
        self.incoming_caller_name = None;
        self.incoming_call_receiver = None;
        self.call_recieved_time = None;
    }
        
    fn reject_incoming_call(&mut self) {
        println!("[UI] Rechazando llamada");
        
        if let (Some(peer), Some(caller_id)) = (&self.peer, self.incoming_caller_id) {
            let mut peer_lock = peer.lock().unwrap();
            let _result = call_logic::reject_call(&mut *peer_lock, caller_id);
        }
        self.incoming_caller_id = None;
        self.incoming_caller_name = None;
        self.incoming_call_receiver = None;
        self.call_recieved_time = None;
        self.state = AppState::UserList;
    }
    
    fn show_stats_panel(&self, ui: &mut egui::Ui) {
        if let Some(ref stats) = self.latest_stats {
            egui::Frame::group(ui.style())
                .fill(egui::Color32::from_rgb(30, 30, 40))
                .show(ui, |ui| {
                    ui.set_width(300.0);
                    ui.horizontal(|ui| {
                        // Columna de envío
                        ui.vertical(|ui| {
                            ui.label(egui::RichText::new("Sent").strong());
                            ui.label(format!("Packets: {}", stats.packets_sent));
                            ui.label(format!("Bytes: {:.2} MB", 
                                stats.octets_sent as f64 / 1_048_576.0));
                        });
                        
                        ui.separator();
                        
                        // Columna de recepción
                        ui.vertical(|ui| {
                            ui.label(egui::RichText::new("Recieved").strong());
                            ui.label(format!("Packets: {}", stats.packets_received));
                            ui.label(format!("Bytes: {:.2} MB", 
                                (stats.packets_received * 1400) as f64 / 1_048_576.0));
                        });
                        
                        ui.separator();
                        
                        // Columna de calidad
                        ui.vertical(|ui| {
                            ui.label(egui::RichText::new("Quality").strong());
                            ui.label(format!("Lost: {}", stats.packets_lost));
                            ui.label(format!("Jitter: {:.2} ms", stats.jitter_ms));
                            if let Some(rtt) = stats.rtt_ms {
                                ui.label(format!("RTT: {:.1} ms", rtt));
                            }
                        });
                    });
                });
        }
    }

    fn show_call_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.heading("En llamada");
            ui.add_space(10.0);
            
            self.show_stats_panel(ui);

            // Video remoto (grande)
            ui.group(|ui| {
                ui.set_max_size(egui::vec2(750.0, 400.0));
                if let Some(texture) = &self.remote_texture {
                    ui.add(
                        egui::Image::new(texture)
                            .fit_to_exact_size(egui::vec2(750.0, 500.0)),
                    );
                } else {
                    ui.vertical_centered(|ui| {
                        ui.add_space(220.0);
                        ui.spinner();
                        ui.label("Esperando video remoto...");
                    });
                }
            });
            
            ui.add_space(10.0);
            
            // Video local (pequeño)
            ui.group(|ui| {
                ui.set_max_size(egui::vec2(300.0, 200.0));
                if let Some(texture) = &self.local_texture {
                    ui.add(
                        egui::Image::new(texture)
                            .fit_to_exact_size(egui::vec2(300.0, 200.0)),
                    );
                } else {
                    ui.vertical_centered(|ui| {
                        ui.add_space(80.0);
                        ui.spinner();
                        ui.label("Esperando video local...");
                    });
                }
            });
            
            ui.add_space(10.0);
            
            if ui.button("🔴 Colgar").clicked() {
                self.end_call();
            }
        });
    }
    
    fn update_video_frames(&mut self, ctx: &egui::Context, setup: &CallSetup) {
        // Actualizar video remoto
        let mut should_disconnect = false;

         if let Some(ref stat_rx) = setup.stat_rx {
            while let Ok(stats) = stat_rx.try_recv() {
                println!("[UI] 📊 Stats recibidas: sent={}, recv={}, lost={}, jitter={:.2}ms", 
                stats.packets_sent, 
                stats.packets_received, 
                stats.packets_lost, 
                stats.jitter_ms
            );
                self.latest_stats = Some(stats);
            }
        }
        
        loop {
            match setup.remote_frame_rx.try_recv() {
                Ok(frame) => {
                    let video = frame.render_egui();
                    match &mut self.remote_texture {
                        Some(texture) => texture.set(video, egui::TextureOptions::default()),
                        None => {
                            self.remote_texture = Some(
                                ctx.load_texture("remote_video", video, egui::TextureOptions::default())
                            );
                        }
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    should_disconnect = true;
                    break;
                }
            }
        }
        
        // Actualizar video local
        while let Ok(frame) = setup.local_frame_rx.try_recv() {
            let video = frame.render_egui();
            match &mut self.local_texture {
                Some(texture) => texture.set(video, egui::TextureOptions::default()),
                None => {
                    self.local_texture = Some(
                        ctx.load_texture("local_video", video, egui::TextureOptions::default())
                    );
                }
            }
        }
        
        if should_disconnect {
            println!("[UI] Conexión perdida");
            self.end_call();
        }
    }
    
    fn end_call(&mut self) {
        println!("[UI] 1. Finalizando llamada...");
        
        // Señalar shutdown
        if let Some(setup) = &self.call_setup {
            println!("[UI] 2. Señalando shutdown...");
            if let Ok(mut lock) = setup.shutdown.write() {
                *lock = true;
                println!("[UI] 3. Shutdown señalado");
            }
        }
        
        println!("[UI] 4. Limpiando estado...");
        // Limpiar estado
        self.call_setup = None;
        self.remote_texture = None;
        self.local_texture = None;
        self.latest_stats = None;
        
        println!("[UI] 5. Cambiando a UserList...");
        self.state = AppState::UserList;
        
        println!("[UI] 6. Intentando hangup en thread...");
        // Hangup en thread separado
        if let Some(peer) = &self.peer {
            let peer_clone = Arc::clone(peer);
            
            thread::spawn(move || {
                println!("[HANGUP-THREAD] 1. Thread iniciado");
                if let Ok(mut peer_lock) = peer_clone.lock() {
                    println!("[HANGUP-THREAD] 2. Lock adquirido");
                    let _ = call_logic::hangup(&mut *peer_lock);
                    println!("[HANGUP-THREAD] 3. Hangup completado");
                } else {
                    println!("[HANGUP-THREAD] ❌ No pudo adquirir lock");
                }
            });
        }
        
        println!("[UI] 7. end_call completado");
    }
}