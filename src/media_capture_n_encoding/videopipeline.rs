use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8, FrameRgb8};
use super::{decodedframeiterator, opencvsource};

use crate::rtp;
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp::rtcp::Rtcp; 
use crate::ice::IceTransport;

use std::io::ErrorKind;
use std::sync::{Arc, RwLock};
use std::thread;
use std::sync::mpsc::{self, Receiver, SyncSender, Sender};
use std::net::SocketAddr;

use super::decodedframeiterator::DecodeFrame;
use std::net::UdpSocket;
use crate::media_capture_n_encoding::mediaerror::MediaError;

use std::time::Duration;

pub struct MediaPipeline {
    ssrc_sender: u32,
    ssrc_receiver: u32,
    shutdown_lock: Arc<RwLock<bool>>,
}

impl MediaPipeline {
    pub fn new(ssrc_sender: u32, ssrc_receiver: u32) -> Self {
        Self {
            ssrc_sender,
            ssrc_receiver,
            shutdown_lock: Arc::new(RwLock::new(false)),
        }
    }

    pub fn shutdown(&self) {
        if let Ok(mut lock) = self.shutdown_lock.write() {
            *lock = true;
            println!("[SHUTDOWN] Shutdown signal sent to all threads");
        }
    }

    pub fn start_sender(
        &self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        feed_local: Option<SyncSender<FrameRgb8>>,
    ) -> Result<(), MediaError> {
        let receiver_rtp_addr = *rtp_transport.remote_addr();
        
        // Extract sockets from transports
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTCP socket".to_string()))?;
        
        // Create shared latest available frame buffer with RwLock
        let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
        
        // Create channel for encoded frames from encoding_thread to sending_thread
        let (tx, rx) = mpsc::sync_channel(0);
        
        // Create channel for messages from sending_thread to encoding_thread
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);
        
        // Create channel for PLI requests from RTCP listener to encoding thread
        let (pli_tx, pli_rx) = mpsc::channel();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        
        // Create capture thread
        let buffer_clone = Arc::clone(&buffer);
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let capture_handle = thread::Builder::new()
            .name("capture-thread".to_string())
            .spawn(move || {
                let _ = Self::capture_loop(buffer_clone, feed_local, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn capture thread".to_string()))?;
        
        // Create RTCP listener thread (receives PLI from receiver)
        let ssrc = self.ssrc_sender;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_listener_handle = thread::Builder::new()
            .name("rtcp-listener-thread".to_string())
            .spawn(move || {
                let _ = Self::rtcp_listener_loop(rtcp_socket, pli_tx, ssrc, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP listener thread".to_string()))?;
        
        // Create encoding thread
        let buffer_clone = Arc::clone(&buffer);
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let encoding_handle = thread::Builder::new()
            .name("encoding-thread".to_string())
            .spawn(move || {
                let _ = Self::encoding_loop(buffer_clone, tx, ready_rx, pli_rx,shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn encoding thread".to_string()))?;
        
        // Create sending thread
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let sending_handle = thread::Builder::new()
            .name("sending-thread".to_string())
            .spawn(move || {
                let _ = Self::sending_loop(rx, ready_tx, rtp_socket, receiver_rtp_addr, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn sending thread".to_string()))?;

        // Join threads
        capture_handle.join().ok();
        rtcp_listener_handle.join().ok();
        encoding_handle.join().ok();
        sending_handle.join().ok();

        Ok(())
    }

    pub fn start_receiver(
        &self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        feed_remote: SyncSender<FrameRgb8>,
    ) -> Result<(), MediaError> {
        let remote_rtcp_addr = *rtcp_transport.remote_addr();
        
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTCP socket".to_string()))?;
        
        let (encoded_tx, encoded_rx) = mpsc::sync_channel(0);
        let (pli_tx, pli_rx) = mpsc::channel();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let receiving_handle = thread::Builder::new()
            .name("receiving-thread".to_string())
            .spawn(move || {
                let _ = Self::receiving_loop(rtp_socket, encoded_tx, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn receiving thread".to_string()))?;
        
        let local_ssrc = self.ssrc_receiver;
        let remote_ssrc = self.ssrc_sender;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_sender_handle = thread::Builder::new()
            .name("rtcp-sender-thread".to_string())
            .spawn(move || {
                let _ = Self::rtcp_sender_loop(rtcp_socket, pli_rx, remote_rtcp_addr, local_ssrc, remote_ssrc, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP sender thread".to_string()))?;
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let decoding_handle = thread::Builder::new()
            .name("decoding-thread".to_string())
            .spawn(move || {
                let _ = Self::decoding_loop(encoded_rx, feed_remote, pli_tx, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn decoding thread".to_string()))?;

        receiving_handle.join().ok();
        rtcp_sender_handle.join().ok();
        decoding_handle.join().ok();

        Ok(())
    }

    // RTCP listener thread
    fn rtcp_listener_loop(
        socket: UdpSocket,
        pli_sender: Sender<()>,
        local_ssrc: u32,
        shutdown_lock: Arc<RwLock<bool>>
    ) -> Result<(), MediaError> {
        println!("[RTCP-LISTENER] Started, listening for PLI requests");
        socket.set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|_| MediaError::SocketError("Failed to set timeout".to_string()))?;
        
        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[RTCP-LISTENER] Shutdown signal received, terminating");
                    break Ok(());
                }
            }
            
            let mut buf = [0u8; 1500];
            
            
            match socket.recv_from(&mut buf) {
                Ok((size, src_addr)) => {
                    match Rtcp::desde_bytes(&buf[..size]) {
                        Ok(rtcp) => {
                            if rtcp.es_pli() {
                                if let Some(ssrc_media) = rtcp.ssrc_media {
                                    if ssrc_media == local_ssrc {
                                        println!("[RTCP-LISTENER] Received PLI request from {} for SSRC {:x}", 
                                            src_addr, ssrc_media);
                                        
                                        if let Err(e) = pli_sender.send(()) {
                                            eprintln!("[RTCP-LISTENER] Failed to send PLI notification: {}", e);
                                            continue;
                                        }
                                    } else {
                                        println!("[RTCP-LISTENER] PLI for different SSRC {:x}, ignoring", ssrc_media);
                                    }
                                }
                            } else if rtcp.es_bye() {
                                println!("[RTCP-LISTENER] Received BYE from {}", src_addr);
                                
                                if let Ok(mut lock) = shutdown_lock.write() {
                                    *lock = true;
                                }
                                break Ok(());
                            }
                        }
                        
                        Err(e) => {
                            eprintln!("[RTCP-LISTENER] RTCP Parsing Error: {}", e);
                            continue;
                        }
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                    println!("[RTCP-LISTENER] Se expiro el timeout de lectura del socket RTCP, shutting down...");
                    if let Ok(mut lock) = shutdown_lock.write() {
                                    *lock = true;
                                }
                                break Ok(());

                }
                Err(e) => {
                    eprintln!("[RTCP-LISTENER] Socket error: {}", e);
                    continue;
                }
            }
        }
    }

    // RTCP sender thread - sends PLI requests when notified by decoder
    fn rtcp_sender_loop(
        socket: UdpSocket,
        pli_receiver: Receiver<()>,
        remote_rtcp_addr: SocketAddr,
        local_ssrc: u32,
        remote_ssrc: u32,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        println!("[RTCP-SENDER] Started, will send PLI to {}", remote_rtcp_addr);
        
        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[RTCP-SENDER] Shutdown signal received, sending BYE packet");
                    // Send BYE packet before terminating
                    let bye_packet = Rtcp::nuevo_bye(local_ssrc, Some("Connection closed".to_string()));
                    let _ = socket.send_to(&bye_packet.a_bytes(), remote_rtcp_addr);
                    break Ok(());
                }
            }

            match pli_receiver.recv_timeout(Duration::from_secs(3)) {
                Ok(()) => {
                    println!("[RTCP-SENDER] Decoder requested keyframe, sending PLI to {}", remote_rtcp_addr);
                    
                    let pli_packet = Rtcp::nuevo_pli(local_ssrc, remote_ssrc);
                    let pli_bytes = pli_packet.a_bytes();
                    
                    match socket.send_to(&pli_bytes, remote_rtcp_addr) {
                        Ok(bytes_sent) => {
                            println!("[RTCP-SENDER] Sent PLI ({} bytes)", bytes_sent);
                        }
                        Err(e) => {
                            eprintln!("[RTCP-SENDER] Failed to send PLI: {}", e);
                            continue;
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // keep-alive: desp lo reemplazaremos por los sender reports
                    socket.send_to(&[], remote_rtcp_addr);
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    eprintln!("[RTCP-SENDER] Channel disconnected");
                    break Ok(());
                }
            }
        }
    }

    // Capture loop
    fn capture_loop(
        buffer: Arc<RwLock<Option<FrameRgb8>>>, 
        feed_local: Option<SyncSender<FrameRgb8>>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut source = opencvsource::OpencvSource::new(0)
            .map_err(|_| MediaError::CaptureError("No se pudo abrir la camara".to_string()))?;
        
        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[CAPTURE] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let nuevo_frame = source.next_frame()
                .map_err(|_| MediaError::CaptureError("No se pudo conseguir un nuevo frame".to_string()))?;

            if let Some(ref sender) = feed_local {
                sender.send(nuevo_frame.clone()).ok();
            }
            
            let mut writer = buffer.write()
                .map_err(|_| MediaError::CaptureError("Hubo un error al tratar de obtener el lock".to_string()))?;

            *writer = Some(nuevo_frame);
        }
    }

    fn encoding_loop(
        buffer: Arc<RwLock<Option<FrameRgb8>>>,
        sender: SyncSender<EncodedFrame>,
        receiver: Receiver<()>,
        pli_receiver: Receiver<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut encoder = H264Encoder::new()
            .map_err(|_| MediaError::EncodingError("No se pudo crear el encoder".to_string()))?;

        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[ENCODING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            match pli_receiver.try_recv() {
                Ok(()) => {
                    encoder.force_intra_frame();
                }
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => {
                    eprintln!("[ENCODING] PLI channel disconnected");
                    Err(MediaError::ChannelError("PLI channel disconnected".to_string()))?;
                }
            }
            
            let encoded = {
                let reader = buffer.read()
                    .map_err(|_| MediaError::CaptureError("no se pudo adquirir el frame actual para leer".to_string()))?;
                
                match reader.as_ref() {
                    Some(frame) => {
                        encoder.encode(frame)
                            .map_err(|_| MediaError::EncodingError("Failed to encode frame".to_string()))?
                    },
                    None => {
                        drop(reader);
                        continue;
                    }
                }
            };
            
            println!("[ENCODING] Sending encoded frame to sending thread");
            if let Err(e) = sender.send(encoded) {
                Err(MediaError::ChannelError(format!("Failed to send encoded frame: {:?}", e)))?;
            }
            
            match receiver.recv() {
                Ok(_) => {
                    println!("[ENCODING] Sending finished sending, continuing");
                    continue;
                },
                Err(_) => {
                    Err(MediaError::ChannelError("No pude recibir de sending_loop".to_string()))?;
                }
            }
        }
    }

    fn sending_loop(
        receiver: Receiver<EncodedFrame>,
        sender: SyncSender<()>,
        socket: UdpSocket,
        receiver_addr: SocketAddr,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut packetizer = H264RtpPacketizer::new(1400, 96);
        let mut timestamp: u32 = 0;
        const TIMESTAMP_INCREMENTO: u32 = 3000;

        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[SENDING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let encoded_frame = receiver.recv()
                .map_err(|_| MediaError::ChannelError("Failed to receive encoded frame".to_string()))?;
            println!("[SENDING] Received encoded frame");

            let (width, height) = encoded_frame.dimensions;
            let data = &encoded_frame.data;
            
            let rtp_packets = packetizer.packetize(data, timestamp);
            
            println!("[SENDER] Sending frame ({}x{}, {} bytes, {} RTP packets)",
                width, height, data.len(), rtp_packets.len());

            for packet in &rtp_packets {
                socket.send_to(packet.as_ref(), receiver_addr)
                    .map_err(|_| MediaError::SocketError("Failed to send packet".to_string()))?;
            }

            timestamp = timestamp.wrapping_add(TIMESTAMP_INCREMENTO);
            
            sender.send(())
                .map_err(|_| MediaError::ChannelError("Failed to send Ok".to_string()))?;
        }
    }

    fn receiving_loop(
        socket: UdpSocket,
        sender: SyncSender<Option<EncodedFrame>>,
        shutdown_lock: Arc<RwLock<bool>>,

    ) -> Result<(), MediaError> {

        socket.set_read_timeout(Some(Duration::from_secs(4)))
            .map_err(|_| MediaError::SocketError("Failed to set timeout".to_string()))?;

        let mut current_timestamp: Option<u32> = None;
        let mut frame_nals: Vec<Vec<u8>> = Vec::new();
        let mut fu_buffer: Vec<u8> = Vec::new();
        let mut last_sequence: Option<u16> = None;

        let mut consecutive_timeouts = 0;
        const MAX_TIMEOUTS: u32 = 3;

        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[RECEIVING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let mut buf = [0u8; 2000];
            match socket.recv_from(&mut buf) {
                Ok((size, _)) => {

                    consecutive_timeouts=0;

                    let Some(rtp_info) = rtp::h264rtp_packetizer::parse_rtp_packet(&buf[..size]) else {
                        eprintln!("Failed to parse RTP packet");
                        continue;
                    };

                    if let Some(last_seq) = last_sequence {
                        let expected_seq = last_seq.wrapping_add(1);
                        if rtp_info.sequence_number != expected_seq {
                            println!("[RECEIVER] Packet loss detected (expected seq {}, got {})",
                                expected_seq, rtp_info.sequence_number);
                            
                            current_timestamp = None;
                            frame_nals.clear();
                            fu_buffer.clear();
                        }
                    }
                    last_sequence = Some(rtp_info.sequence_number);

                    if current_timestamp != Some(rtp_info.timestamp) {
                        if !frame_nals.is_empty() {
                            println!("[RECEIVER] Incomplete frame discarded, moving to new frame");
                        }
                        
                        current_timestamp = Some(rtp_info.timestamp);
                        frame_nals.clear();
                        fu_buffer.clear();
                    }

                    let nal_type = rtp_info.payload[0] & 0x1F;
                    
                    match nal_type {
                        1..=23 => {
                            frame_nals.push(rtp_info.payload);
                        }
                        24 => {
                            let nals = rtp::h264rtp_packetizer::depacketize_rtp_payload(&rtp_info.payload);
                            frame_nals.extend(nals);
                        }
                        28 => {
                            let fu_header = rtp_info.payload[1];
                            let start = (fu_header & 0x80) != 0;
                            let end = (fu_header & 0x40) != 0;
                            let nal_type = fu_header & 0x1F;
                            
                            if start {
                                fu_buffer.clear();
                                let fu_indicator = rtp_info.payload[0];
                                let nri = (fu_indicator >> 5) & 0x03;
                                let reconstructed_header = (nri << 5) | nal_type;
                                fu_buffer.push(reconstructed_header);
                                fu_buffer.extend_from_slice(&rtp_info.payload[2..]);
                            } else {
                                fu_buffer.extend_from_slice(&rtp_info.payload[2..]);
                            }
                            
                            if end {
                                frame_nals.push(fu_buffer.clone());
                                fu_buffer.clear();
                            }
                        }
                        _ => {
                            eprintln!("Unknown NAL type: {}", nal_type);
                        }
                    }

                    if rtp_info.marker {
                        let mut frame_data = Vec::new();
                        for nal in &frame_nals {
                            frame_data.extend_from_slice(&[0x00, 0x00, 0x01]);
                            frame_data.extend_from_slice(nal);
                        }

                        println!("[RECEIVER] Received complete frame ({} NALs, {} bytes total)",
                            frame_nals.len(), frame_data.len());

                        sender.send(Some(EncodedFrame {
                            data: frame_data,
                            dimensions: (1920, 1080),
                        })).ok();

                        current_timestamp = None;
                        frame_nals.clear();
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock ||
                                    e.kind() == std::io::ErrorKind::TimedOut => {
                    consecutive_timeouts += 1;
                    println!("[RECEIVER] Timeout {} of {} (no data for 4s)", 
                        consecutive_timeouts, MAX_TIMEOUTS);
                    
                    if consecutive_timeouts >= MAX_TIMEOUTS {
                        println!("[RECEIVER] REMOTE PEER DISCONNECTED (no data for 12s)");
                        
                        if let Ok(mut lock) = shutdown_lock.write() {
                            *lock = true;
                        }
                        
                        break Ok(());
                    }
                    continue;
                }
                Err(_e) => {
                    continue;
                }
            }
        }
    }

    fn decoding_loop(
        receiver: Receiver<Option<EncodedFrame>>,
        sender: SyncSender<FrameRgb8>,
        pli_requester: Sender<()>,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut decoder = decodedframeiterator::H264Decoder::new()
            .map_err(|_| MediaError::DecodingError("no se pudo crear el decoder".to_string()))?;
        
        let mut contador_errores_seguidos = 0;
        loop {

            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[DECODING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let encoded_option = receiver.recv()
                .map_err(|_| MediaError::ChannelError("no se pudo leer del channel recv->decoder".to_string()))?;

            match encoded_option {
                Some(encoded_frame) => {
                    match decoder.decode(&encoded_frame) {
                        Ok(Some(frame)) => {
                            contador_errores_seguidos = 0;
                            sender.send(frame)
                                .map_err(|_| MediaError::ChannelError("no se pudo usar el canal".to_string()))?;
                        },
                        _ => {
                            contador_errores_seguidos += 1;
                            if contador_errores_seguidos >= 10 {
                                decoder.reset_decoder()?;
                                contador_errores_seguidos = 0;
                            }
                            println!("[DECODER] Error decoding frame, requesting keyframe via RTCP");
                            pli_requester.send(())
                                .map_err(|_| MediaError::ChannelError("no se pudo notificar al rtcp sender".to_string()))?;
                            continue;
                        },
                    }
                }
                None => {
                    continue;
                }
            }
        }
    }

    pub fn start_receiver_with_ui(
        &self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        ui_sender: Sender<FrameRgb8>,
        disconnect_notifier: Sender<()>,
    ) -> Result<(), MediaError> {
        let sender_rtcp_addr = *rtcp_transport.remote_addr();
        
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;
        
        // Send initial PLI request
        let pli_packet = Rtcp::nuevo_pli(self.ssrc_receiver, self.ssrc_sender);
        rtcp_socket.send_to(&pli_packet.a_bytes(), sender_rtcp_addr)
            .map_err(|_| MediaError::SocketError("Failed to send initial PLI request".to_string()))?;
        
        let rtcp_socket_clone = rtcp_socket.try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;
        
        let (tx, rx) = mpsc::sync_channel(0);
        let (tx1, rx1) = mpsc::sync_channel(0);
        let (pli_request_tx, pli_request_rx) = mpsc::channel::<()>();
        
        let shutdown_lock = Arc::clone(&self.shutdown_lock);

        let local_ssrc = self.ssrc_receiver;
        let remote_ssrc = self.ssrc_sender;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_sender_handle = thread::Builder::new()
            .name("rtcp-sender-thread".to_string())
            .spawn(move || {
                let _ = Self::rtcp_sender_loop(rtcp_socket_clone, pli_request_rx, sender_rtcp_addr, local_ssrc, remote_ssrc, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP sender thread".to_string()))?;
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let receiving_handle = thread::Builder::new()
            .name("receiving-thread".to_string())
            .spawn(move || {
                let _ = Self::receiving_loop(rtp_socket, tx, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn receiving thread".to_string()))?;
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let disconnect_notifier_clone = disconnect_notifier.clone();
        let decoding_handle = thread::Builder::new()
            .name("decoding-thread".to_string())
            .spawn(move || {
                let result = Self::decoding_loop(rx, tx1, pli_request_tx, shutdown_clone);
                if result.is_ok() {
                    disconnect_notifier_clone.send(()).ok();
                }
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn decoding thread".to_string()))?;
        
        Self::displaying_loop_ui(rx1, ui_sender);
        
        rtcp_sender_handle.join().ok();
        receiving_handle.join().ok();
        decoding_handle.join().ok();
        
        Ok(())
    }

    fn displaying_loop_ui(receiver: Receiver<FrameRgb8>, ui_sender: Sender<FrameRgb8>) {
        loop {
            match receiver.recv() {
                Ok(frame) => {
                    if ui_sender.send(frame).is_err() {
                        println!("[DISPLAY-UI] UI closed, stopping display loop");
                        break;
                    }
                }
                Err(e) => {
                    eprintln!("[DISPLAY-UI] Error receiving frame: {:?}", e);
                    break;
                }
            }
        }
    }
}

// For backward compatibility, keep the original functions
pub fn main_thread_sender(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    feed_local: Option<SyncSender<FrameRgb8>>,
) -> Result<(), MediaError> {
    let pipeline = MediaPipeline::new(ssrc_sender, ssrc_receiver);
    pipeline.start_sender(rtp_transport, rtcp_transport, feed_local)
}

// pub fn main_thread_receiver_with_ui(
//     rtp_transport: IceTransport,
//     rtcp_transport: IceTransport,
//     ssrc_sender: u32,
//     ssrc_receiver: u32,
//     ui_sender: Sender<FrameRgb8>,
// ) -> Result<(), MediaError> {
//     let pipeline = MediaPipeline::new(ssrc_sender, ssrc_receiver);
//     pipeline.start_receiver_with_ui(rtp_transport, rtcp_transport, ui_sender)
// }