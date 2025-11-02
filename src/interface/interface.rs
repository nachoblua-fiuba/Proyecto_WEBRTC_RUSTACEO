use crate::ice::{Component, IceAgent};
use crate::media_capture_n_encoding::{framergb8::FrameRgb8, videopipeline};
use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::peer::Peer;
use crate::peer::signaling::Signaling;
use crate::peer::transport::TcpTransport;
use eframe::egui;
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver};
use std::thread;

#[derive(Default)]
enum AppState {
    #[default]
    Home,
    InCall,
}

pub struct ChatApp {
    state: AppState,
    signaling_ip: String,  // dónde está corriendo el signaling_server
    my_ip: String,         // IP que se publica en la Identity
    my_port: String,       // puerto local que se publica (distinto para A y B)
    frame_receiver: Option<Receiver<FrameRgb8>>,
    texture: Option<egui::TextureHandle>,
}

impl Default for ChatApp {
    fn default() -> Self {
        Self {
            //Caso Peer A                               Caso Peer B
            state: AppState::Home,
             signaling_ip: "192.168.10.119".to_string(),
            my_ip: "192.168.10.91".to_string(),         
            my_port: "9000".to_string(),        
            frame_receiver: None,
            texture: None,
        }
        //Levanta signaling server
    }
}

impl eframe::App for ChatApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if let Some(receiver) = &self.frame_receiver {
            while let Ok(frame) = receiver.try_recv() {
                let video = frame.render_egui();
                match &mut self.texture {
                    Some(texture) => texture.set(video, egui::TextureOptions::default()),
                    None => {
                        self.texture =
                            Some(ctx.load_texture("video", video, egui::TextureOptions::default()))
                    }
                }
            }
            ctx.request_repaint();
        }

        egui::CentralPanel::default().show(ctx, |ui| match &self.state {
            AppState::Home => self.show_home_screen(ui, ctx),
            AppState::InCall => self.show_call_screen(ui),
        });
    }
}

impl ChatApp {

    fn start_initial_peer(signaling_ip: String, my_ip: String, my_port: String, ui_tx: std::sync::mpsc::Sender<FrameRgb8>) -> Result<(), PeerError>{
        let addr = format!("{my_ip}:{my_port}");
        let identity = Identity::new("peer_a", "Peer A", None, Some(&addr));
        let signaling = Signaling::new();
        let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

        let stream = TcpStream::connect(&format!("{signaling_ip}:9000"))
            .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;
        let transport = TcpTransport::new(stream);
        peer.connect_server(transport)?;

        let mut agent: IceAgent = peer.start_videocall()?;

        let transports = peer.receive_answer_and_connect(&mut agent)?;

        let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;

        // let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
        // let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream

        let ssrc_sender = peer.get_ssrc_sender()[0].id();
        let ssrc_receiver = peer.get_ssrc_receiver()[0].id();

        {
            let rtp_send = rtp_transport.clone();
            let rtcp_send = rtcp_transport.clone();
            thread::spawn(move || {
                videopipeline::main_thread_sender(rtp_send, rtcp_send, ssrc_sender, ssrc_receiver);
            });
        }

        videopipeline::main_thread_receiver_with_ui(rtp_transport, rtcp_transport, ssrc_receiver, ssrc_sender, ui_tx);

        Ok(())
    }

    fn start_joining_peer(signaling_ip: String, my_ip: String, my_port: String, ui_tx: std::sync::mpsc::Sender<FrameRgb8>,) -> Result<(), PeerError>{
        let addr = format!("{my_ip}:{my_port}");
        let identity = Identity::new("peer_b", "Peer B", None, Some(&addr));
        let signaling = Signaling::new();
        let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

        let stream = TcpStream::connect(&format!("{signaling_ip}:9000"))
        .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;

        let transport = TcpTransport::new(stream);
        peer.connect_server(transport)?;

        peer.view_videocalls()?;
        let calls = peer.receive_calls()?;

        let call_id = &calls[0];
        peer.choice_videocall(call_id)?;
        let transports = peer.join_videocall(call_id)?;

        let (rtp_transport, rtcp_transport) = split_rtp_rtcp(transports)?;

        // let ssrc_a: u32 = 0x12345678;
        // let ssrc_b: u32 = 0x87654321;

        let ssrc_sender = peer.get_ssrc_sender()[0].id();
        let ssrc_receiver = peer.get_ssrc_receiver()[0].id();

        {
            let rtp_send = rtp_transport.clone();
            let rtcp_send = rtcp_transport.clone();
            thread::spawn(move || {
                videopipeline::main_thread_sender(rtp_send, rtcp_send, ssrc_sender, ssrc_receiver);
            });
        }

        videopipeline::main_thread_receiver_with_ui(rtp_transport, rtcp_transport, ssrc_receiver, ssrc_sender, ui_tx);

        Ok(())
    }

    fn show_home_screen(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
         ui.vertical_centered(|ui| {
            ui.add_space(40.0);
            ui.heading("Chat Rustáceo P2P");
            ui.add_space(15.0);

            ui.label("1) Corré el signaling_server");
            ui.label("2) Elegí si querés INICIAR o UNIRTE");
            ui.add_space(20.0);

            ui.label("IP del signaling_server (sin puerto):");
            ui.text_edit_singleline(&mut self.signaling_ip);

            ui.add_space(10.0);
            ui.label("Mi IP (la que le muestro al otro peer):");
            ui.text_edit_singleline(&mut self.my_ip);

            ui.add_space(10.0);
            ui.label("Mi puerto local (A: 9000, B: 9001):");
            ui.text_edit_singleline(&mut self.my_port);

            ui.add_space(15.0);


            //Iniciar llamada
            if ui.button("Iniciar llamada").clicked() {
                let (tx, rx) = mpsc::channel();
                self.frame_receiver = Some(rx);
                self.texture = None;
                self.state = AppState::InCall;

                let signaling_ip = self.signaling_ip.clone();
                let my_ip = self.my_ip.clone();
                let my_port = self.my_port.clone();

                thread::spawn(move || {
                    if let Err(e) =
                        ChatApp::start_initial_peer(signaling_ip, my_ip, my_port, tx)
                    {
                        eprintln!("[UI] error peer_a: {e}");
                    }
                });
            }

            ui.add_space(8.0);

            //Unirse a llamada
            if ui.button("Unirse a llamada").clicked() {
                let (tx, rx) = mpsc::channel();
                self.frame_receiver = Some(rx);
                self.texture = None;
                self.state = AppState::InCall;

                let signaling_ip = self.signaling_ip.clone();
                let my_ip = self.my_ip.clone();
                let my_port = self.my_port.clone();

                thread::spawn(move || {
                    if let Err(e) =
                        ChatApp::start_joining_peer(signaling_ip, my_ip, my_port, tx)
                    {
                        eprintln!("[UI] error peer_b: {e}");
                    }
                });
            }

            ui.add_space(20.0);
            if ui.button("Salir").clicked() {
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
            }
        });
    }

    fn show_call_screen(&mut self, ui: &mut egui::Ui) {
        ui.vertical(|ui| {
            ui.heading("En llamada");
            ui.add_space(10.0);

            ui.group(|ui| {
                ui.set_min_size(egui::vec2(750.0, 400.0));
                if let Some(texture) = &self.texture {
                    ui.add(
                        egui::Image::new(texture)
                            .fit_to_exact_size(egui::vec2(750.0, 500.0)),
                    );
                } else {
                    ui.vertical_centered(|ui| {
                        ui.add_space(120.0);
                        ui.spinner();
                        ui.label("Esperando video...");
                    });
                }
            });

            ui.add_space(10.0);
            if ui.button("Terminar").clicked() {
                self.frame_receiver = None;
                self.texture = None;
                self.state = AppState::Home;
            }
        });
    }
}


fn split_rtp_rtcp(transports: Vec<crate::ice::IceTransport>) -> Result<(crate::ice::IceTransport, crate::ice::IceTransport), PeerError> {
    let mut rtp_transport = None;
    let mut rtcp_transport = None;
    for t in transports {
        if *t.component() == Component::RTP {
            rtp_transport = Some(t);
        } else {
            rtcp_transport = Some(t);
        }
    }
    let rtp = rtp_transport.ok_or_else(|| {
        PeerError::SignalingError("No vino transport RTP desde el otro peer".into())
    })?;
    let rtcp = rtcp_transport.ok_or_else(|| {
        PeerError::SignalingError("No vino transport RTCP desde el otro peer".into())
    })?;
    Ok((rtp, rtcp))
}