use crate::config::utils::load_int;
use crate::logger::SimpleLogger;
use crate::ui::call_logic;
use crate::ui::interface::{AppState, ChatApp};
use crate::ui::ui_logic;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

pub fn handle_call_timeout(app: &mut ChatApp) {
    if let Some(init_time) = app.call_recieved_time {
        let logger = SimpleLogger::new("UI_CALL_TIMEOUT", "videocall.log");
        let timer_callee = load_int("peer", "timer_callee").unwrap_or(28);
        if init_time.elapsed() > Duration::from_secs(timer_callee) {
            logger.info("se acabo el tiempo, rechazando llamada");
            if let (Some(peer), Some(caller_id)) = (&app.peer, app.incoming_caller_id) {
                let mut peer_lock = match peer.lock() {
                    Ok(lock) => lock,
                    Err(_) => return,
                };
                let _result = call_logic::send_timeout(&mut peer_lock, caller_id);
            }
            app.incoming_caller_id = None;
            app.incoming_caller_name = None;
            app.incoming_call_receiver = None;
            app.call_recieved_time = None;
            app.state = AppState::UserList;
        }
    }
}

pub fn setup_call(app: &mut ChatApp) {
    if let Some(receiver) = &app.call_setup_receiver {
        match receiver.try_recv() {
            Ok(Ok(Some(setup))) => {
                // Extraer los canales de archivo del CallSetup antes de moverlo
                let file_tx = setup.file_tx.clone();
                let file_rx = setup.file_rx.as_ref().map(|_| ());
                
                app.call_setup = Some(setup);
                
                // Configurar los canales de transferencia de archivos en la app
                if let Some(tx) = file_tx {
                    app.file_tx = Some(tx);
                }
                
                // Mover el receiver desde CallSetup a app
                if file_rx.is_some() {
                    if let Some(ref mut setup) = app.call_setup {
                        app.file_rx = setup.file_rx.take();
                    }
                }
                
                app.call_setup_receiver = None;
                app.state = AppState::InCall;
                
                let logger = SimpleLogger::new("UI_SETUP_CALL", "videocall.log");
                logger.info("Llamada configurada con canales SCTP listos");
            }
            Ok(Ok(None)) => {
                handle_no_call(app);
            }
            Ok(Err(e)) => {
                let logger = SimpleLogger::new("UI_CALL_ERROR", "videocall.log");
                logger.error(&format!("Error en llamada: {}", e));
                app.state = AppState::UserList;
                app.call_setup_receiver = None;
            }
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => {
                app.state = AppState::UserList;
                app.call_setup_receiver = None;
            }
        }
    }
}

fn handle_no_call(app: &mut ChatApp) {
    let logger = SimpleLogger::new("UI_CALL_NO_TRANSPORT", "videocall.log");
    logger.error("Llamada no establecida - peer remoto rechazó o no hay transports");

    if let Some(peer) = &app.peer {
        let peer_clone = Arc::clone(peer);
        thread::spawn(move || {
            if let Ok(mut peer_lock) = peer_clone.lock() {
                let _ = call_logic::hangup(&mut peer_lock);
            }
        });
    }
    app.state = AppState::UserList;
    app.call_setup_receiver = None;
}

pub fn receive_call(app: &mut ChatApp) {
    if let Some(receiver) = &app.incoming_call_receiver {
        match receiver.try_recv() {
            Ok((caller_id, caller_name)) => {
                app.incoming_caller_id = Some(caller_id);
                app.incoming_caller_name = Some(caller_name);
                app.state = AppState::IncomingCall;
            }
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => {
                app.incoming_call_receiver = None;
            }
        }
    }
}

pub fn handle_frame_update(app: &mut ChatApp, ctx: &egui::Context) {
    if app.state == AppState::InCall 
        && let Some(setup) = app.call_setup.take() {
            ui_logic::update_video_frames(app, ctx, &setup);
            app.call_setup = Some(setup);
        }
}

pub fn refresh_users(app: &mut ChatApp) {
    if (app.state == AppState::UserList || app.state == AppState::IncomingCall)
        && app.last_user_refresh.elapsed() > Duration::from_secs(2)
    {
        ui_logic::refresh_users(app);
        app.last_user_refresh = Instant::now();
    }
}

pub fn process_file_events(app: &mut ChatApp) {
    if let Some(rx) = &app.file_rx {
        while let Ok(event) = rx.try_recv() {
            app.file_transfer_state.handle_ui_event(event);
        }
    }
    
    if app.file_transfer_state.has_pending_requests() {
        app.file_transfer_state.show_transfer_window = true;
    }
}