use crate::config::utils::load_int;
use crate::logger::SimpleLogger;
use crate::ui::call_logic;
use crate::ui::interface::{AppState, ChatApp};
use crate::ui::ui_logic;
use crate::ui::file_interface::{FileTransferAction, FileTransferItem, FileTransferState};
use crate::sctp::file_transfer_message::UiEvent;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};
use std::path::PathBuf;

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
            Ok(Ok(Some(mut setup))) => {
                app.sctp_manager = setup.sctp_manager.take();
                app.sctp_rx = setup.sctp_rx.take();
                
                app.call_setup = Some(setup);
                app.call_setup_receiver = None;
                app.state = AppState::InCall;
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

pub fn handle_file_transfer_events(app: &mut ChatApp) {
    if app.state != AppState::InCall {
        return;
    }

    let mut events = Vec::new();

    if let Some(ref mut rx) = app.sctp_rx {
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
    }

    for event in events {
        process_writer_event(app, event);
    }
}

fn process_writer_event(app: &mut ChatApp, event: UiEvent) {
    match event {
        UiEvent::TransferStarted { path, stream_id } => {
            eprintln!("📨 [UI] Transfer iniciado: {:?}, stream={}", path, stream_id);

            let updated = if let Some(transfer) = app.file_transfer_manager.transfers.iter_mut()
                .find(|t| !t.is_incoming && t.stream_id == u16::MAX && t.path.as_ref() == Some(&path)) {
                eprintln!("📨 [UI] Actualizando stream_id temporal {} → {}", u16::MAX, stream_id);
                transfer.stream_id = stream_id;
                true
            } else {
                false
            };

            if !updated {
                eprintln!("⚠️  [UI] No se encontró transfer con ID temporal para {:?}", path);
            }

            app.file_transfer_manager.set_state(stream_id, FileTransferState::Sending);
        }
        UiEvent::TransferWaitingAccept { path } => {
            eprintln!("📨 [UI] Esperando aceptación: {:?}", path);
        }
        UiEvent::TransferReceived { file_name, size, stream_id, response_tx } => {
            eprintln!("📨 [UI] Solicitud de archivo recibida: {} ({} bytes), stream={}", 
                     file_name, size, stream_id);
            let transfer = FileTransferItem::new_incoming(
                file_name,
                size as u64,
                stream_id,
                response_tx,
            );
            app.file_transfer_manager.add_transfer(transfer);
        }
        UiEvent::TransferSending { path: _, stream_id, total_size, bytes_sent } => {
            eprintln!("📊 [UI] Progreso: stream={}, {}/{} bytes", stream_id, bytes_sent, total_size);
            app.file_transfer_manager.update_progress(stream_id, bytes_sent);
        }
        UiEvent::TransferCompleted { path, stream_id } => {
            eprintln!("✅ [UI] Transfer completado: {:?}, stream={}", path, stream_id);
            app.file_transfer_manager.set_state(stream_id, FileTransferState::Completed);
        }
        UiEvent::TransferFailed { path } => {
            eprintln!("❌ [UI] Transfer fallido: {:?}", path);
            if let Some(stream_id) = app.file_transfer_manager.find_by_path(&path) {
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Failed);
            }
        }
        UiEvent::TransferCanceled { path } => {
            eprintln!("🚫 [UI] Transfer cancelado: {:?}", path);
            if let Some(stream_id) = app.file_transfer_manager.find_by_path(&path) {
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Canceled);
            }
        }
        UiEvent::TransferRejected { path } => {
            eprintln!("❌ [UI] Transfer rechazado: {:?}", path);
            if let Some(stream_id) = app.file_transfer_manager.find_by_path(&path) {
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Rejected);
            }
        }
        _ => {
            eprintln!("⚠️  [UI] Evento no manejado: {:?}", event);
        }
    }
}

pub fn handle_file_transfer_action(app: &mut ChatApp, action: FileTransferAction) {
    match action {
        FileTransferAction::Accept(stream_id) => {
            eprintln!("✅ [UI-ACTION] Usuario aceptó transfer stream={}", stream_id);
            if let Some(response_tx) = app.file_transfer_manager.take_response_tx(stream_id) {
                let downloads_dir = PathBuf::from("./downloads");
                if !downloads_dir.exists() {
                    if let Err(e) = std::fs::create_dir_all(&downloads_dir) {
                        eprintln!("🔴 [UI-ACTION] Error creando carpeta downloads: {:?}", e);
                        return;
                    }
                }

                let filename = if let Some(transfer) = app.file_transfer_manager.find_by_stream_id(stream_id) {
                    transfer.filename.clone()
                } else {
                    format!("received_file_{}", stream_id)
                };

                let save_path = downloads_dir.join(filename);
                eprintln!("✅ [UI-ACTION] Guardando en: {:?}", save_path);

                if let Some(transfer) = app.file_transfer_manager.find_by_stream_id_mut(stream_id) {
                    transfer.path = Some(save_path.clone());
                }

                let _ = response_tx.send(UiEvent::TransferAccepted { path: save_path });
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Receiving);
            }
        }
        FileTransferAction::Reject(stream_id) => {
            eprintln!("❌ [UI-ACTION] Usuario rechazó transfer stream={}", stream_id);
            if let Some(response_tx) = app.file_transfer_manager.take_response_tx(stream_id) {
                let _ = response_tx.send(UiEvent::TransferRejectedWriter);
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Rejected);
            }
        }
        FileTransferAction::Cancel(stream_id) => {
            eprintln!("🚫 [UI-ACTION] Usuario canceló transfer stream={}", stream_id);
            if let Some(ref sctp_manager) = app.sctp_manager {
                let _ = sctp_manager.ui_tx.send(UiEvent::CancelFile { stream_id });
                app.file_transfer_manager.set_state(stream_id, FileTransferState::Canceled);
            }
        }
    }
}