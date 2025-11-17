// use crate::ice::{Component, IceAgent};
// use crate::media_capture_n_encoding::videopipeline::MediaPipeline;
// use crate::media_capture_n_encoding::{framergb8::FrameRgb8, videopipeline, videopipeline_ui};
// use crate::peer::errors::PeerError;
// use crate::peer::identity::Identity;
// use crate::peer::peer::Peer;
// use crate::peer::signaling::Signaling;
// use crate::peer::transport::TcpTransport;
// use eframe::egui;
// use std::net::TcpStream;
// use std::sync::Arc;
// use std::sync::mpsc::{self, Receiver, TryRecvError};
// use std::thread;

// #[derive(Default)]
// enum AppState {
//     #[default]
//     Home,
//     InCall,
// }

// pub struct ChatApp {
//     state: AppState,
//     signaling_ip: String,
//     my_ip: String,
//     frame_receiver: Option<Receiver<FrameRgb8>>,
//     my_frame_receiver: Option<Receiver<FrameRgb8>>,
//     texture: Option<egui::TextureHandle>,
//     my_texture: Option<egui::TextureHandle>,
//     media_pipeline: Option<Arc<MediaPipeline>>
// }

// impl Default for ChatApp {
//     fn default() -> Self {
//         Self {
//             state: AppState::Home,
//             signaling_ip: "192.168.10.91".to_string(),
//             my_ip: "192.168.10.91".to_string(),              
//             frame_receiver: None,
//             my_frame_receiver: None,
//             texture: None,
//             my_texture: None,
//             media_pipeline: None,
//         }
//     }
// }

// impl eframe::App for ChatApp {
//     fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
//         // Check if frame_receiver is disconnected
//         if let Some(receiver) = &self.frame_receiver {
//             let mut should_shutdown = false;
            
//             loop {
//                 match receiver.try_recv() {
//                     Ok(frame) => {
//                         let video = frame.render_egui();
//                         match &mut self.texture {
//                             Some(texture) => texture.set(video, egui::TextureOptions::default()),
//                             None => {
//                                 self.texture =
//                                     Some(ctx.load_texture("video", video, egui::TextureOptions::default()))
//                             }
//                         }
//                     }
//                     Err(TryRecvError::Empty) => break,
//                     Err(TryRecvError::Disconnected) => {
//                         // Channel is closed, trigger shutdown
//                         should_shutdown = true;
//                         break;
//                     }
//                 }
//             }
            
//             if should_shutdown {
//                 self.shutdown_call();
//             }
//         }

//         if let Some(receiver) = &self.my_frame_receiver{
//             while let Ok(frame) = receiver.try_recv() {
//                 let video = frame.render_egui();
//                 match &mut self.my_texture {
//                     Some(texture) => texture.set(video, egui::TextureOptions::default()),
//                     None => {
//                         self.my_texture =
//                             Some(ctx.load_texture("video", video, egui::TextureOptions::default()))
//                     }
//                 }
//             }
//         }

//         ctx.request_repaint();

//         egui::CentralPanel::default().show(ctx, |ui| match &self.state {
//             AppState::Home => self.show_home_screen(ui, ctx),
//             AppState::InCall => self.show_call_screen(ui),
//         });
//     }
// }

// impl ChatApp {

//     fn start_initial_peer(signaling_ip: String, my_ip: String, ui_tx: std::sync::mpsc::Sender<FrameRgb8>, feed_local: Option<std::sync::mpsc::SyncSender<FrameRgb8>>) -> Result<Arc<MediaPipeline>, PeerError>{
//         let addr = format!("{my_ip}:9001");
//         let identity = Identity::new("peer_a", "Peer A", None, Some(&addr));
//         let signaling = Signaling::new();
//         let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

//         let stream = TcpStream::connect(format!("{signaling_ip}:9000"))
//             .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;
//         let transport = TcpTransport::new(stream);
//         peer.connect_server(transport)?;

//         let mut agent: IceAgent = peer.start_videocall()?;

//         let transports = peer.receive_answer_and_connect(&mut agent)?;

//         let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;

//         let ssrc_sender = peer.get_ssrc_sender()[0].id();
//         let ssrc_receiver = peer.get_ssrc_receiver()[0].id();

//         let pipeline = Arc::new(MediaPipeline::new(ssrc_sender, ssrc_receiver));

//         {
//             let rtp_send = rtp_transport.clone();
//             let rtcp_send = rtcp_transport.clone();
//             let pipeline_clone = Arc::clone(&pipeline);
//             thread::spawn(move || {
//                 let _ = pipeline_clone.start_sender(rtp_send, rtcp_send, feed_local);
//             });
//         }

//         {
//             let pipeline_clone = Arc::clone(&pipeline);
//             thread::spawn(move || {
//                 let _ = pipeline_clone.start_receiver_with_ui(rtp_transport, rtcp_transport, ui_tx);
//             });
//         }

//         Ok(pipeline)
//     }

//     fn start_joining_peer(signaling_ip: String, my_ip: String, ui_tx: std::sync::mpsc::Sender<FrameRgb8>,feed_local: Option<std::sync::mpsc::SyncSender<FrameRgb8>>) -> Result<Arc<MediaPipeline>, PeerError>{
//         let addr = format!("{my_ip}:9002");
//         let identity = Identity::new("peer_b", "Peer B", None, Some(&addr));
//         let signaling = Signaling::new();
//         let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

//         let stream = TcpStream::connect(format!("{signaling_ip}:9000"))
//         .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;

//         let transport = TcpTransport::new(stream);
//         peer.connect_server(transport)?;

//         peer.view_videocalls()?;
//         let calls = peer.receive_calls()?;

//         let call_id = &calls[0];
//         peer.choice_videocall(call_id)?;
//         let transports = peer.join_videocall(call_id)?;

//         let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;

//         let ssrc_sender = peer.get_ssrc_sender()[0].id();
//         let ssrc_receiver = peer.get_ssrc_receiver()[0].id();

//         let pipeline = Arc::new(MediaPipeline::new(ssrc_sender, ssrc_receiver));

//         {
//             let rtp_send = rtp_transport.clone();
//             let rtcp_send = rtcp_transport.clone();
//             let pipeline_clone = Arc::clone(&pipeline);
//             thread::spawn(move || {
//                 let _ = pipeline_clone.start_sender(rtp_send, rtcp_send, feed_local);
//             });
//         }

//         {
//             let pipeline_clone = Arc::clone(&pipeline);
//             thread::spawn(move || {
//                 let _ = pipeline_clone.start_receiver_with_ui(rtp_transport, rtcp_transport, ui_tx);
//             });
//         }
        
//         Ok(pipeline)
//     }

//     fn shutdown_call(&mut self) {
//         println!("[UI] Connection lost - shutting down call...");
        
//         if let Some(pipeline) = &self.media_pipeline {
//             pipeline.shutdown();
//         }

//         self.media_pipeline = None;
//         self.frame_receiver = None;
//         self.my_frame_receiver = None;
//         self.texture = None;
//         self.my_texture = None;
//         self.state = AppState::Home;
//     }

//     fn show_home_screen(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
//          ui.vertical_centered(|ui| {
//             ui.add_space(40.0);
//             ui.heading("Chat Rustaceo");
//             ui.add_space(15.0);

//             ui.label("Introduce la IP del Signaling Server:");
//             ui.text_edit_singleline(&mut self.signaling_ip);

//             ui.add_space(10.0);
//             ui.label("Introduce tu IP:");
//             ui.text_edit_singleline(&mut self.my_ip);

//             ui.add_space(15.0);


//             //Iniciar llamada
//             if ui.button("Iniciar llamada").clicked() {
//                 let (tx, rx) = mpsc::channel();
//                 let (my_tx, my_rx) = mpsc::sync_channel::<FrameRgb8>(1);
//                 self.frame_receiver = Some(rx);
//                 self.my_frame_receiver = Some(my_rx);
//                 self.texture = None;
//                 self.my_texture = None;
//                 self.state = AppState::InCall;

//                 let signaling_ip = self.signaling_ip.clone();
//                 let my_ip = self.my_ip.clone();

//                 let (pipeline_tx, pipeline_rx) = mpsc::sync_channel::<Arc<MediaPipeline>>(1);

//                 thread::spawn(move || {
//                     match ChatApp::start_initial_peer(signaling_ip, my_ip, tx, Some(my_tx)) {
//                         Ok(pipeline) => {
//                             let _ = pipeline_tx.send(pipeline);
//                         }
//                         Err(e) => {
//                             eprintln!("[UI] Error peer initial: {e}");
//                         }
//                     }
//                 });

//                 if let Ok(pipeline) = pipeline_rx.recv() {
//                     self.media_pipeline = Some(pipeline);
//                 }
//             }

//             ui.add_space(8.0);

//             //Unirse a llamada
//             if ui.button("Unirse a llamada").clicked() {
//                 let (tx, rx) = mpsc::channel();
//                 let (my_tx, my_rx) = mpsc::sync_channel::<FrameRgb8>(1);
//                 self.frame_receiver = Some(rx);
//                 self.my_frame_receiver = Some(my_rx);
//                 self.texture = None;
//                 self.my_texture = None;
//                 self.state = AppState::InCall;

//                 let signaling_ip = self.signaling_ip.clone();
//                 let my_ip = self.my_ip.clone();

//                 let (pipeline_tx, pipeline_rx) = mpsc::sync_channel::<Arc<MediaPipeline>>(1);

//                 thread::spawn(move || {
//                     match ChatApp::start_joining_peer(signaling_ip, my_ip, tx, Some(my_tx)) {
//                         Ok(pipeline) => {
//                             let _ = pipeline_tx.send(pipeline);
//                         }
//                         Err(e) => {
//                             eprintln!("[UI] Error peer joining: {e}");
//                         }
//                     }
//                 });

//                 if let Ok(pipeline) = pipeline_rx.recv() {
//                     self.media_pipeline = Some(pipeline);
//                 }
//             }

//             ui.add_space(20.0);
//             if ui.button("Salir").clicked() {
//                 ctx.send_viewport_cmd(egui::ViewportCommand::Close);
//             }
//         });
//     }

//     fn show_call_screen(&mut self, ui: &mut egui::Ui) {
//         ui.vertical_centered(|ui| {
//             ui.heading("En llamada");
//             ui.add_space(10.0);

//             ui.horizontal(|ui|{
//                 ui.group(|ui| {
//                     ui.set_max_size(egui::vec2(750.0, 500.0));
//                     if let Some(texture) = &self.texture {
//                         ui.add(
//                             egui::Image::new(texture)
//                                 .fit_to_exact_size(egui::vec2(750.0, 500.0)),
//                         );
//                     } else {
//                         ui.vertical_centered(|ui| {
//                             ui.add_space(120.0);
//                             ui.spinner();
//                             ui.label("Esperando video...");
//                         });
//                     }
//                 });
//             });
//         });
//         ui.vertical_centered(|ui|{  
//                 ui.group(|ui| {
//                 ui.set_max_size(egui::vec2(300.0, 300.0));
//                 if let Some(my_texture) = &self.my_texture {
//                     ui.add(
//                         egui::Image::new(my_texture)
//                             .fit_to_exact_size(egui::vec2(300.0, 300.0)),
//                     );
//                 } else {
//                     ui.vertical_centered(|ui| {
//                         ui.add_space(120.0);
//                         ui.spinner();
//                         ui.label("Esperando video...");
//                     });
//                 }
//             });
//             ui.add_space(10.0);
//             if ui.button("Terminar").clicked() {
//                 self.shutdown_call();
//             }
//         });
//     }
// }


// fn split_rtp_rtcp(transports: Vec<crate::ice::IceTransport>) -> Result<(crate::ice::IceTransport, crate::ice::IceTransport), PeerError> {
//     let mut rtp_transport = None;
//     let mut rtcp_transport = None;
//     for t in transports {
//         if *t.component() == Component::RTP {
//             rtp_transport = Some(t);
//         } else {
//             rtcp_transport = Some(t);
//         }
//     }
//     let rtp = rtp_transport.ok_or_else(|| {
//         PeerError::SignalingError("No vino transport RTP desde el otro peer".into())
//     })?;
//     let rtcp = rtcp_transport.ok_or_else(|| {
//         PeerError::SignalingError("No vino transport RTCP desde el otro peer".into())
//     })?;
//     Ok((rtp, rtcp))
// }