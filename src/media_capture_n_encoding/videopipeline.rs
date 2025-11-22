use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8, FrameRgb8};
use super::{decodedframeiterator, opencvsource};

use crate::rtp;
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp::rtcp::Rtcp;
use crate::rtp::srtp::{SrtpContext, SrtcpContext, SrtpError};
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

// ========== MEDIA PIPELINE SENDER ==========

pub struct MediaPipelineSender {
    ssrc_sender: u32,
    ssrc_receiver: u32,
    shutdown_lock: Arc<RwLock<bool>>,
    srtp_send: Option<SrtpContext>,
    srtcp_recv: Option<SrtcpContext>,
}

impl MediaPipelineSender {
    pub fn new(ssrc_sender: u32, ssrc_receiver: u32, shutdown_lock: Arc<RwLock<bool>>) -> Self {
        Self {
            ssrc_sender,
            ssrc_receiver,
            shutdown_lock,
            srtp_send: None,
            srtcp_recv: None,
        }
    }

    pub fn initialize_srtp(
        &mut self,
        dtls_keying_material: &[u8],
        i_am_client: bool,
    ) -> Result<(), MediaError> {
        if dtls_keying_material.len() != 60 {
            return Err(MediaError::CryptoError(
                "DTLS keying material debe ser 60 bytes".to_string()
            ));
        }

        println!("[SRTP-INIT-SENDER] Inicializando SRTP/SRTCP desde DTLS keying material");

        let client_key: [u8; 16] = dtls_keying_material[0..16]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract client key".to_string()))?;
        let server_key: [u8; 16] = dtls_keying_material[16..32]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract server key".to_string()))?;
        let client_salt: [u8; 14] = dtls_keying_material[32..46]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract client salt".to_string()))?;
        let server_salt: [u8; 14] = dtls_keying_material[46..60]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract server salt".to_string()))?;

        let (send_key, send_salt, recv_key, recv_salt) = if i_am_client {
            (client_key, client_salt, server_key, server_salt)
        } else {
            (server_key, server_salt, client_key, client_salt)
        };

        self.srtp_send = Some(SrtpContext::new(send_key, send_salt, self.ssrc_sender));
        self.srtcp_recv = Some(SrtcpContext::new(recv_key, recv_salt, self.ssrc_receiver));

        println!("[SRTP-INIT-SENDER] ✓ SRTP/SRTCP inicializados correctamente");
        Ok(())
    }

    pub fn shutdown(&self) {
        if let Ok(mut lock) = self.shutdown_lock.write() {
            *lock = true;
            println!("[SHUTDOWN-SENDER] Shutdown signal sent to all threads");
        }
    }

    pub fn start(
        &mut self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        feed_local: Option<SyncSender<FrameRgb8>>,
    ) -> Result<(), MediaError> {
        if self.srtp_send.is_none() || self.srtcp_recv.is_none() {
            return Err(MediaError::CryptoError(
                "SRTP no inicializado. Llama a initialize_srtp() primero".to_string()
            ));
        }

        let receiver_rtp_addr = *rtp_transport.remote_addr();
        
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTCP socket".to_string()))?;
        
        let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
        
        let (tx, rx) = mpsc::sync_channel(0);
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);
        let (pli_tx, pli_rx) = mpsc::channel();

        let srtp_send = self.srtp_send.take().unwrap();
        let srtcp_recv = self.srtcp_recv.take().unwrap();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        
        // Capture thread
        let buffer_clone = Arc::clone(&buffer);
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let capture_handle = thread::Builder::new()
            .name("capture-thread".to_string())
            .spawn(move || {
                let _ = Self::capture_loop(buffer_clone, feed_local, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn capture thread".to_string()))?;
        
        // RTCP listener
        let ssrc = self.ssrc_receiver;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_listener_handle = thread::Builder::new()
            .name("rtcp-listener-thread".to_string())
            .spawn(move || {
                let _ = Self::srtcp_listener_loop(rtcp_socket, pli_tx, ssrc, srtcp_recv, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP listener thread".to_string()))?;
        
        // Encoding thread
        let buffer_clone = Arc::clone(&buffer);
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let encoding_handle = thread::Builder::new()
            .name("encoding-thread".to_string())
            .spawn(move || {
                let _ = Self::encoding_loop(buffer_clone, tx, ready_rx, pli_rx, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn encoding thread".to_string()))?;
        
        // Sending thread
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let sending_handle = thread::Builder::new()
            .name("sending-thread".to_string())
            .spawn(move || {
                let _ = Self::srtp_sending_loop(rx, ready_tx, rtp_socket, receiver_rtp_addr, srtp_send, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn sending thread".to_string()))?;

        capture_handle.join().ok();
        rtcp_listener_handle.join().ok();
        encoding_handle.join().ok();
        sending_handle.join().ok();

        Ok(())
    }

    // Private helper methods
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
                    println!("[ENCODING] PLI received, forcing keyframe");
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
            
            if let Err(e) = sender.send(encoded) {
                Err(MediaError::ChannelError(format!("Failed to send encoded frame: {:?}", e)))?;
            }
            match receiver.recv() {
                Ok(_) => {
                    continue;
                },
                Err(_) => {
                    Err(MediaError::ChannelError("No pude recibir de sending_loop".to_string()))?;
                }
            }
        }
    }

    fn srtcp_listener_loop(
        socket: UdpSocket,
        pli_sender: Sender<()>,
        local_ssrc: u32,
        mut srtcp_recv: SrtcpContext,
        shutdown_lock: Arc<RwLock<bool>>
    ) -> Result<(), MediaError> {
        println!("[SRTCP-LISTENER] Started, listening for encrypted PLI requests");
        socket.set_read_timeout(Some(Duration::from_secs(10)))
            .map_err(|_| MediaError::SocketError("Failed to set timeout".to_string()))?;
        
        loop {
            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[SRTCP-LISTENER] Shutdown signal received, terminating");
                    break Ok(());
                }
            }
            
            let mut buf = [0u8; 1500];
            
            match socket.recv_from(&mut buf) {
                Ok((size, src_addr)) => {
                    let rtcp_packet = match srtcp_recv.unprotect(&buf[..size]) {
                        Ok(packet) => packet,
                        Err(SrtpError::AuthenticationFailed) => {
                            eprintln!("[SRTCP-LISTENER] ⚠️  Authentication failed");
                            continue;
                        }
                        Err(SrtpError::ReplayDetected) => {
                            eprintln!("[SRTCP-LISTENER] 🔁 Replay detected");
                            continue;
                        }
                        Err(e) => {
                            eprintln!("[SRTCP-LISTENER] Decryption error: {:?}", e);
                            continue;
                        }
                    };

                    match Rtcp::desde_bytes(&rtcp_packet) {
                        Ok(rtcp) => {
                            if rtcp.es_pli() {
                                if let Some(ssrc_media) = rtcp.ssrc_media {
                                    if ssrc_media == local_ssrc {
                                        println!("[SRTCP-LISTENER] ✓ Received encrypted PLI from {} for SSRC {:x}", 
                                            src_addr, ssrc_media);
                                        
                                        if let Err(e) = pli_sender.send(()) {
                                            eprintln!("[SRTCP-LISTENER] Failed to send PLI notification: {}", e);
                                            continue;
                                        }
                                    }
                                }
                            } else if rtcp.es_bye() {
                                println!("[SRTCP-LISTENER] Received BYE from {}", src_addr);
                                
                                if let Ok(mut lock) = shutdown_lock.write() {
                                    *lock = true;
                                }
                                break Ok(());
                            }
                        }
                        Err(e) => {
                            eprintln!("[SRTCP-LISTENER] RTCP Parsing Error: {}", e);
                            continue;
                        }
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::TimedOut => {
                    println!("[SRTCP-LISTENER] Read timeout, shutting down...");
                    // if let Ok(mut lock) = shutdown_lock.write() {
                    //     *lock = true;
                    // }
                    // break Ok(());
                }
                Err(e) => {
                    eprintln!("[SRTCP-LISTENER] Socket error: {}", e);
                    continue;
                }
            }
        }
    }

    fn srtp_sending_loop(
        receiver: Receiver<EncodedFrame>,
        sender: SyncSender<()>,
        socket: UdpSocket,
        receiver_addr: SocketAddr,
        mut srtp_send: SrtpContext,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut packetizer = H264RtpPacketizer::new(1400, 96);
        let mut timestamp: u32 = 0;
        const TIMESTAMP_INCREMENTO: u32 = 3000;

        loop {
            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[SRTP-SENDING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let encoded_frame = receiver.recv()
                .map_err(|_| MediaError::ChannelError("Failed to receive encoded frame".to_string()))?;
            
            let (width, height) = encoded_frame.dimensions;
            let data = &encoded_frame.data;
            
            let rtp_packets = packetizer.packetize(data, timestamp);
            
            println!("[SRTP-SENDER] Encrypting and sending frame ({}x{}, {} RTP packets)",
                width, height, rtp_packets.len());

            for rtp_packet in &rtp_packets {
                match srtp_send.protect(rtp_packet) {
                    Ok(srtp_packet) => {
                        socket.send_to(&srtp_packet, receiver_addr)
                            .map_err(|_| MediaError::SocketError("Failed to send SRTP packet".to_string()))?;
                    }
                    Err(e) => {
                        eprintln!("[SRTP-SENDER] Failed to protect packet: {:?}", e);
                        continue;
                    }
                }
            }

            timestamp = timestamp.wrapping_add(TIMESTAMP_INCREMENTO);
            
            sender.send(())
                .map_err(|_| MediaError::ChannelError("Failed to send Ok".to_string()))?;
        }
    }
}

// ========== MEDIA PIPELINE RECEIVER ==========

pub struct MediaPipelineReceiver {
    ssrc_sender: u32,
    ssrc_receiver: u32,
    shutdown_lock: Arc<RwLock<bool>>,
    srtp_recv: Option<SrtpContext>,
    srtcp_send: Option<SrtcpContext>,
}

impl MediaPipelineReceiver {
    pub fn new(ssrc_sender: u32, ssrc_receiver: u32,shutdown_lock: Arc<RwLock<bool>>) -> Self {
        Self {
            ssrc_sender,
            ssrc_receiver,
            shutdown_lock,
            srtp_recv: None,
            srtcp_send: None,
        }
    }

    pub fn initialize_srtp(
        &mut self,
        dtls_keying_material: &[u8],
        i_am_client: bool,
    ) -> Result<(), MediaError> {
        if dtls_keying_material.len() != 60 {
            return Err(MediaError::CryptoError(
                "DTLS keying material debe ser 60 bytes".to_string()
            ));
        }

        println!("[SRTP-INIT-RECEIVER] Inicializando SRTP/SRTCP desde DTLS keying material");

        let client_key: [u8; 16] = dtls_keying_material[0..16]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract client key".to_string()))?;
        let server_key: [u8; 16] = dtls_keying_material[16..32]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract server key".to_string()))?;
        let client_salt: [u8; 14] = dtls_keying_material[32..46]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract client salt".to_string()))?;
        let server_salt: [u8; 14] = dtls_keying_material[46..60]
            .try_into()
            .map_err(|_| MediaError::CryptoError("Failed to extract server salt".to_string()))?;

        let (send_key, send_salt, recv_key, recv_salt) = if i_am_client {
            (client_key, client_salt, server_key, server_salt)
        } else {
            (server_key, server_salt, client_key, client_salt)
        };

        self.srtp_recv = Some(SrtpContext::new(recv_key, recv_salt, self.ssrc_receiver));
        self.srtcp_send = Some(SrtcpContext::new(send_key, send_salt, self.ssrc_sender));

        println!("[SRTP-INIT-RECEIVER] ✓ SRTP/SRTCP inicializados correctamente");
        Ok(())
    }

    pub fn shutdown(&self) {
        if let Ok(mut lock) = self.shutdown_lock.write() {
            *lock = true;
            println!("[SHUTDOWN-RECEIVER] Shutdown signal sent to all threads");
        }
    }

    pub fn start(
        &mut self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        feed_remote: SyncSender<FrameRgb8>,
    ) -> Result<(), MediaError> {
        if self.srtp_recv.is_none() || self.srtcp_send.is_none() {
            return Err(MediaError::CryptoError(
                "SRTP no inicializado. Llama a initialize_srtp() primero".to_string()
            ));
        }

        let remote_rtcp_addr = *rtcp_transport.remote_addr();
        
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::CloningError("Failed to clone RTCP socket".to_string()))?;
        
        let (encoded_tx, encoded_rx) = mpsc::sync_channel(0);
        let (pli_tx, pli_rx) = mpsc::channel();

        let srtp_recv = self.srtp_recv.take().unwrap();
        let srtcp_send = self.srtcp_send.take().unwrap();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);
        
        // Receiving loop
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let receiving_handle = thread::Builder::new()
            .name("receiving-thread".to_string())
            .spawn(move || {
                let _ = Self::srtp_receiving_loop(rtp_socket, encoded_tx, srtp_recv, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn receiving thread".to_string()))?;
        
        // RTCP sender
        let local_ssrc = self.ssrc_receiver;
        let remote_ssrc = self.ssrc_sender;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_sender_handle = thread::Builder::new()
            .name("rtcp-sender-thread".to_string())
            .spawn(move || {
                let _ = Self::srtcp_sender_loop(rtcp_socket, pli_rx, remote_rtcp_addr, local_ssrc, remote_ssrc, srtcp_send, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP sender thread".to_string()))?;
        
        // Decoding thread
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

    pub fn start_with_ui(
        &mut self,
        rtp_transport: IceTransport,
        rtcp_transport: IceTransport,
        ui_sender: Sender<FrameRgb8>,
    ) -> Result<(), MediaError> {
        if self.srtp_recv.is_none() || self.srtcp_send.is_none() {
            return Err(MediaError::CryptoError(
                "SRTP no inicializado. Llama a initialize_srtp() primero".to_string()
            ));
        }

        let sender_rtcp_addr = *rtcp_transport.remote_addr();
        
        let rtp_socket = rtp_transport.socket().try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTP socket".to_string()))?;
        let rtcp_socket = rtcp_transport.socket().try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;
        
        // Send initial encrypted PLI
        let pli_packet = Rtcp::nuevo_pli(self.ssrc_receiver, self.ssrc_sender);
        let rtcp_bytes = pli_packet.a_bytes();
        
        let mut temp_srtcp = self.srtcp_send.as_mut().unwrap();
        if let Ok(srtcp_bytes) = temp_srtcp.protect(&rtcp_bytes) {
            rtcp_socket.send_to(&srtcp_bytes, sender_rtcp_addr)
                .map_err(|_| MediaError::SocketError("Failed to send initial encrypted PLI".to_string()))?;
            println!("[SRTP-INIT] ✓ Sent initial encrypted PLI request");
        }
        
        let rtcp_socket_clone = rtcp_socket.try_clone()
            .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;
        
        let (tx, rx) = mpsc::sync_channel(0);
        let (tx1, rx1) = mpsc::sync_channel(0);
        let (pli_request_tx, pli_request_rx) = mpsc::channel::<()>();
        
        let srtp_recv = self.srtp_recv.take().unwrap();
        let srtcp_send = self.srtcp_send.take().unwrap();

        let shutdown_lock = Arc::clone(&self.shutdown_lock);

        let local_ssrc = self.ssrc_receiver;
        let remote_ssrc = self.ssrc_sender;
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let rtcp_sender_handle = thread::Builder::new()
            .name("rtcp-sender-thread".to_string())
            .spawn(move || {
                let _ = Self::srtcp_sender_loop(rtcp_socket_clone, pli_request_rx, sender_rtcp_addr, local_ssrc, remote_ssrc, srtcp_send, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn RTCP sender thread".to_string()))?;
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let receiving_handle = thread::Builder::new()
            .name("receiving-thread".to_string())
            .spawn(move || {
                let _ = Self::srtp_receiving_loop(rtp_socket, tx, srtp_recv, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn receiving thread".to_string()))?;
        
        let shutdown_clone = Arc::clone(&shutdown_lock);
        let decoding_handle = thread::Builder::new()
            .name("decoding-thread".to_string())
            .spawn(move || {
                let _ = Self::decoding_loop(rx, tx1, pli_request_tx, shutdown_clone);
            })
            .map_err(|_| MediaError::SpawnError("Failed to spawn decoding thread".to_string()))?;
        
        Self::displaying_loop_ui(rx1, ui_sender);
        
        rtcp_sender_handle.join().ok();
        receiving_handle.join().ok();
        decoding_handle.join().ok();
        
        Ok(())
    }

    // Private helper methods
    fn srtcp_sender_loop(
        socket: UdpSocket,
        pli_receiver: Receiver<()>,
        remote_rtcp_addr: SocketAddr,
        local_ssrc: u32,
        remote_ssrc: u32,
        mut srtcp_send: SrtcpContext,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        println!("[SRTCP-SENDER] Started, will send encrypted PLI to {}", remote_rtcp_addr);
        
        loop {
            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[SRTCP-SENDER] Shutdown signal received, sending encrypted BYE packet");
                    
                    let bye_packet = Rtcp::nuevo_bye(local_ssrc, Some("Connection closed".to_string()));
                    let rtcp_bytes = bye_packet.a_bytes();
                    
                    if let Ok(srtcp_bytes) = srtcp_send.protect(&rtcp_bytes) {
                        let _ = socket.send_to(&srtcp_bytes, remote_rtcp_addr);
                    }
                    
                    break Ok(());
                }
            }

            match pli_receiver.recv_timeout(Duration::from_secs(3)) {
                Ok(()) => {
                    println!("[SRTCP-SENDER] Decoder requested keyframe, sending encrypted PLI");
                    
                    let pli_packet = Rtcp::nuevo_pli(local_ssrc, remote_ssrc);
                    let rtcp_bytes = pli_packet.a_bytes();
                    
                    match srtcp_send.protect(&rtcp_bytes) {
                        Ok(srtcp_bytes) => {
                            match socket.send_to(&srtcp_bytes, remote_rtcp_addr) {
                                Ok(bytes_sent) => {
                                    println!("[SRTCP-SENDER] ✓ Sent encrypted PLI ({} bytes)", bytes_sent);
                                }
                                Err(e) => {
                                    eprintln!("[SRTCP-SENDER] Failed to send PLI: {}", e);
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("[SRTCP-SENDER] Failed to protect PLI: {:?}", e);
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    eprintln!("[SRTCP-SENDER] Channel disconnected");
                    break Ok(());
                }
            }
        }
    }

    fn srtp_receiving_loop(
        socket: UdpSocket,
        sender: SyncSender<Option<EncodedFrame>>,
        mut srtp_recv: SrtpContext,
        shutdown_lock: Arc<RwLock<bool>>,
    ) -> Result<(), MediaError> {
        let mut current_timestamp: Option<u32> = None;
        let mut frame_nals: Vec<Vec<u8>> = Vec::new();
        let mut fu_buffer: Vec<u8> = Vec::new();
        let mut last_sequence: Option<u16> = None;
        
        loop {
            if let Ok(lock) = shutdown_lock.read() {
                if *lock {
                    println!("[SRTP-RECEIVING] Shutdown signal received, terminating");
                    break Ok(());
                }
            }

            let mut buf = [0u8; 2000];
            match socket.recv_from(&mut buf) {
                Ok((size, _)) => {
                    let rtp_packet = match srtp_recv.unprotect(&buf[..size]) {
                        Ok(packet) => packet,
                        Err(SrtpError::AuthenticationFailed) => {
                            eprintln!("[SRTP-RECEIVING] ⚠️  Authentication failed - packet corrupted or wrong keys");
                            continue;
                        }
                        Err(SrtpError::ReplayDetected) => {
                            eprintln!("[SRTP-RECEIVING] 🔁 Replay attack detected");
                            continue;
                        }
                        Err(e) => {
                            eprintln!("[SRTP-RECEIVING] Decryption error: {:?}", e);
                            continue;
                        }
                    };

                    let Some(rtp_info) = rtp::h264rtp_packetizer::parse_rtp_packet(&rtp_packet) else {
                        eprintln!("[SRTP-RECEIVING] Failed to parse RTP packet");
                        continue;
                    };

                    if let Some(last_seq) = last_sequence {
                        let expected_seq = last_seq.wrapping_add(1);
                        if rtp_info.sequence_number != expected_seq {
                            println!("[SRTP-RECEIVER] Packet loss detected (expected seq {}, got {})",
                                expected_seq, rtp_info.sequence_number);
                            
                            current_timestamp = None;
                            frame_nals.clear();
                            fu_buffer.clear();
                        }
                    }
                    last_sequence = Some(rtp_info.sequence_number);

                    if current_timestamp != Some(rtp_info.timestamp) {
                        if !frame_nals.is_empty() {
                            println!("[SRTP-RECEIVER] Incomplete frame discarded");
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
                            eprintln!("[SRTP-RECEIVER] Unknown NAL type: {}", nal_type);
                        }
                    }

                    if rtp_info.marker {
                        let mut frame_data = Vec::new();
                        for nal in &frame_nals {
                            frame_data.extend_from_slice(&[0x00, 0x00, 0x01]);
                            frame_data.extend_from_slice(nal);
                        }

                        println!("[SRTP-RECEIVER] ✓ Received complete encrypted frame ({} NALs, {} bytes)",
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
                            println!("[DECODER] Error decoding frame, requesting keyframe via SRTCP");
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

// ========== CONVENIENCE FUNCTIONS ==========

pub fn create_sender_pipeline(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    dtls_keying_material: &[u8],
    i_am_client: bool,
    feed_local: Option<SyncSender<FrameRgb8>>,
    shutdown_lock: Arc<RwLock<bool>>,
) -> Result<(), MediaError> {
    let mut pipeline = MediaPipelineSender::new(ssrc_sender, ssrc_receiver, shutdown_lock);
    pipeline.initialize_srtp(dtls_keying_material, i_am_client)?;
    pipeline.start(rtp_transport, rtcp_transport, feed_local)
}

pub fn create_receiver_pipeline(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    dtls_keying_material: &[u8],
    i_am_client: bool,
    feed_remote: SyncSender<FrameRgb8>,
    shutdown_lock: Arc<RwLock<bool>>,
) -> Result<(), MediaError> {
    let mut pipeline = MediaPipelineReceiver::new(ssrc_sender, ssrc_receiver, shutdown_lock);
    pipeline.initialize_srtp(dtls_keying_material, i_am_client)?;
    pipeline.start(rtp_transport, rtcp_transport, feed_remote)
}

pub fn create_receiver_pipeline_with_ui(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    dtls_keying_material: &[u8],
    i_am_client: bool,
    ui_sender: Sender<FrameRgb8>,
    shutdown_lock: Arc<RwLock<bool>>
) -> Result<(), MediaError> {
    let mut pipeline = MediaPipelineReceiver::new(ssrc_sender, ssrc_receiver,shutdown_lock);
    pipeline.initialize_srtp(dtls_keying_material, i_am_client)?;
    pipeline.start_with_ui(rtp_transport, rtcp_transport, ui_sender)
}

// Add to MediaPipelineSender
impl MediaPipelineSender {
    pub fn get_shutdown_lock(&self) -> Arc<RwLock<bool>> {
        Arc::clone(&self.shutdown_lock)
    }
}

// Add to MediaPipelineReceiver  
impl MediaPipelineReceiver {
    pub fn get_shutdown_lock(&self) -> Arc<RwLock<bool>> {
        Arc::clone(&self.shutdown_lock)
    }
}