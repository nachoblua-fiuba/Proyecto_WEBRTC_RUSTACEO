use crate::logger::SimpleLogger;
use crate::peer::authenticator::ProcessedEvent;
use crate::ui::call_logic::{self, CallSetup, UserInfo};
use crate::ui::interface::{AppState, ChatApp};
use crate::ui::file_interface::FileTransferItem;
use crate::sctp::file_transfer_message::UiEvent;
use std::fs;
use std::path::PathBuf;
use std::sync::mpsc::TryRecvError;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Instant;
use crate::ui::file_interface::FileTransferState;
use crate::media_capture_n_encoding::audio_manager::AudioManager;

pub fn handle_login(app: &mut ChatApp) {
    match call_logic::login(
        &app.server_ip,
        app.server_port,
        &app.username,
        &app.password,
    ) {
        Ok((peer, user_id)) => {
            let peer_arc = Arc::new(Mutex::new(peer));
            app.peer = Some(peer_arc);
            app.user_id = Some(user_id);
            app.state = AppState::UserList;
            app.error_message = None;
            refresh_users(app);
        }

        Err(e) => {
            app.error_message = Some(format!("Error: {:?}", e));
        }
    }
}

pub fn handle_register(app: &mut ChatApp) {
    match call_logic::register(
        &app.server_ip,
        app.server_port,
        &app.username,
        &app.password,
    ) {
        Ok(_) => {
            app.success_message =
                Some("Registro exitoso. Ahora puedes iniciar sesión.".to_string());
            app.show_register = false;
        }
        Err(e) => {
            app.error_message = Some(format!("Error: {:?}", e));
        }
    }
}

pub fn refresh_users(app: &mut ChatApp) {
    if let Some(peer) = &app.peer {
        let event_opt = {
            let mut peer_lock = match peer.lock() {
                Ok(lock) => lock,
                Err(_) => return,
            };
            let _ = call_logic::get_users(&mut peer_lock);
            peer_lock.get_event_user_call()
        };

        if let Ok(Some(event)) = event_opt {
            match event {
                ProcessedEvent::Users(u) => {
                    let mut users_vec: Vec<UserInfo> = u
                        .into_iter()
                        .map(|(id, (name, status))| UserInfo { id, name, status })
                        .filter(|u| Some(u.id) != app.user_id)
                        .collect();

                    sort_user(&mut users_vec);
                    app.users = users_vec;
                }
                ProcessedEvent::Call(id, username) => {
                    handle_incoming_call(app, id, username);
                }
            }
        }
    }
}

fn sort_user(users_vec: &mut [UserInfo]) {
    users_vec.sort_by(|user1, user2| {
        let priority1 = match user1.status.as_str() {
            "connected" => 0,
            "busy" => 1,
            "disconnected" => 2,
            _ => 3,
        };

        let priority2 = match user2.status.as_str() {
            "connected" => 0,
            "busy" => 1,
            "disconnected" => 2,
            _ => 3,
        };

        match priority1.cmp(&priority2) {
            std::cmp::Ordering::Equal => user1.id.cmp(&user2.id),
            other => other,
        }
    });
}

pub fn handle_incoming_call(app: &mut ChatApp, caller_id: u64, username: String) {
    app.call_recieved_time = Some(Instant::now());
    app.incoming_caller_id = Some(caller_id);
    app.incoming_caller_name = Some(username);
    app.state = AppState::IncomingCall;
}

pub fn initiate_call(app: &mut ChatApp, callee_id: u64) {
    if let Some(peer) = &app.peer {
        let (tx, rx) = mpsc::channel();
        let peer_clone = Arc::clone(peer);
        let input_idx = app.selected_input_index;
        let output_idx = app.selected_output_index;

        thread::spawn(move || {
            let mut peer_lock = match peer_clone.lock() {
                Ok(lock) => lock,
                Err(_) => return,
            };
            let result = call_logic::initiate_call(
                &mut peer_lock, 
                callee_id, 
                input_idx, 
                output_idx
            );
            let _ = tx.send(result);
        });

        app.call_setup_receiver = Some(rx);
        app.state = AppState::Waiting;
    }
}

pub fn logout(app: &mut ChatApp) {
    if let Some(peer) = &app.peer {
        let mut peer_lock = match peer.lock() {
                Ok(lock) => lock,
                Err(_) => return,
            };
        let _ = call_logic::hangup(&mut peer_lock);
    }

    // Reset completo
    *app = ChatApp::default();
}

pub fn accept_incoming_call(app: &mut ChatApp) {
    if let (Some(peer), Some(caller_id)) = (&app.peer, app.incoming_caller_id) {
        let (tx, rx) = mpsc::channel();
        let peer_clone = Arc::clone(peer);
        let users_clone = app.users.clone();
        let input_idx = app.selected_input_index;
        let output_idx = app.selected_output_index;

        thread::spawn(move || {
            let mut peer_lock = match peer_clone.lock() {
                Ok(lock) => lock,
                Err(_) => return,
            };
            let result = call_logic::accept_call(
                &mut peer_lock, 
                caller_id, 
                users_clone,
                input_idx,
                output_idx
            );
            let _ = tx.send(result);
        });

        app.call_setup_receiver = Some(rx);
    }
    app.incoming_caller_id = None;
    app.incoming_caller_name = None;
    app.incoming_call_receiver = None;
    app.call_recieved_time = None;
}

pub fn reject_incoming_call(app: &mut ChatApp) {
    if let (Some(peer), Some(caller_id)) = (&app.peer, app.incoming_caller_id) {
        let mut peer_lock = match peer.lock() {
                Ok(lock) => lock,
                Err(_) => return,
            };
        let users_clone = app.users.clone();
        let _result = call_logic::reject_call(&mut peer_lock, caller_id, users_clone);
    }
    app.incoming_caller_id = None;
    app.incoming_caller_name = None;
    app.incoming_call_receiver = None;
    app.call_recieved_time = None;
    app.state = AppState::UserList;
}

pub fn update_video_frames(app: &mut ChatApp, ctx: &egui::Context, setup: &CallSetup) {
    if let Some(ref stat_rx) = setup.stat_rx {
        while let Ok(stats) = stat_rx.try_recv() {
            let logger = SimpleLogger::new("UI_STATS", "stats.log");
            logger.info(&format!(
                "Stats recibidas: sent={}, recv={}, lost={}, jitter={:.2}ms",
                stats.packets_sent, stats.packets_received, stats.packets_lost, stats.jitter_ms
            ));
            app.latest_stats = Some(stats);
        }
    }

    let should_disconnect = update_remote_frames(app, ctx, setup);

    update_local_frames(app, ctx, setup);

    if should_disconnect {
        end_call(app);
    }
}

fn update_remote_frames(app: &mut ChatApp, ctx: &egui::Context, setup: &CallSetup) -> bool {
    let mut should_disconnect = false;
    loop {
        match setup.remote_frame_rx.try_recv() {
            Ok(frame) => {
                let video = frame.render_egui();
                match &mut app.remote_texture {
                    Some(texture) => texture.set(video, egui::TextureOptions::default()),
                    None => {
                        app.remote_texture = Some(ctx.load_texture(
                            "remote_video",
                            video,
                            egui::TextureOptions::default(),
                        ));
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
    should_disconnect
}

fn update_local_frames(app: &mut ChatApp, ctx: &egui::Context, setup: &CallSetup) {
    while let Ok(frame) = setup.local_frame_rx.try_recv() {
        let video = frame.render_egui();
        match &mut app.local_texture {
            Some(texture) => texture.set(video, egui::TextureOptions::default()),
            None => {
                app.local_texture =
                    Some(ctx.load_texture("local_video", video, egui::TextureOptions::default()));
            }
        }
    }
}

pub fn end_call(app: &mut ChatApp) {

    if let Some(ref sctp_manager) = app.sctp_manager {
        for transfer in &app.file_transfer_manager.transfers {
            if transfer.is_incoming 
                && (transfer.state == FileTransferState::Receiving 
                    || transfer.state == FileTransferState::WaitingAccept) 
            {
                let _ = sctp_manager.ui_tx_writer.send(
                    UiEvent::CancelFile { stream_id: transfer.stream_id }
                );
            }
        }
    }
    // Señalar shutdown
    if let Some(setup) = &app.call_setup
        && let Ok(mut lock) = setup.shutdown.write() {
            *lock = true;
        }

    // Limpiar estado
    app.call_setup = None;
    app.remote_texture = None;
    app.local_texture = None;
    app.latest_stats = None;
    app.file_transfer_manager.transfers.clear();
    app.file_transfer_manager.show_window = false;
    app.sctp_manager = None;
    app.sctp_rx_reader = None;
    app.sctp_rx_writer = None;

    app.state = AppState::UserList;

    // Hangup en thread separado
    if let Some(peer) = &app.peer {
        let peer_clone = Arc::clone(peer);

        thread::spawn(move || {
            if let Ok(mut peer_lock) = peer_clone.lock() {
                let _ = call_logic::hangup(&mut peer_lock);
            }
        });
    }
}

pub fn send_file(app: &mut ChatApp, path: PathBuf) {
    use crate::logger::logger::SimpleLogger;
    let logger = SimpleLogger::new("SEND_FILE", "videocall.log");
    
    logger.info(&format!("[SEND_FILE] Intentando enviar: {:?}", path));
    
    if let Some(ref sctp_manager) = app.sctp_manager {
        if let Ok(metadata) = fs::metadata(&path) {
            let size = metadata.len();
            
            // ✅ NO generamos stream_id aquí - SCTP lo hará
            // Usamos u16::MAX como marcador temporal
            let temp_stream_id = u16::MAX;
            
            logger.info(&format!("[SEND_FILE] Archivo: size={}, esperando stream_id de SCTP...", size));

            let transfer = FileTransferItem::new_outgoing(
                path.clone(),
                size,
                temp_stream_id,  // ← ID temporal
            );

            app.file_transfer_manager.add_transfer(transfer);
            logger.info("[SEND_FILE] Transfer agregado a UI con ID temporal");

            // SendFile NO incluye stream_id - SCTP lo generará
            match sctp_manager.ui_tx_reader.send(UiEvent::SendFile { path: path.clone() }) {
                Ok(_) => logger.info(&format!("[SEND_FILE] ✓ Comando enviado al READER thread: {:?}", path)),
                Err(e) => {
                    logger.error(&format!("[SEND_FILE] ✗ Error enviando comando: {:?}", e));
                    logger.error("[SEND_FILE] El thread READER está muerto - los canales SCTP se cerraron");
                }
            }
        } else {
            logger.error(&format!("[SEND_FILE] ✗ No se pudo leer metadata de: {:?}", path));
        }
    } else {
        logger.error("[SEND_FILE] ✗ sctp_manager es None!");
    }
}