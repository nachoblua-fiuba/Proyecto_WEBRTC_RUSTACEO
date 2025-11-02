use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8, FrameRgb8};
use super::{decodedframeiterator, opencvsource};

use crate::media_capture_n_encoding::opencvsource::OpencvSource;
use crate::rtp;
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp::rtcp::Rtcp; // Import RTCP module
use crate::ice::IceTransport; // Import ICE transport
use std::net::TcpStream;
use std::sync::{Arc, RwLock};
use std::thread;
use std::sync::mpsc::{self, Receiver, SyncSender, Sender};

use std::net::{SocketAddr, TcpListener};

use std::io::Write;

use super::decodedframeiterator::{DecodeFrame, H264Decoder};

use opencv::highgui;

use std::io::{BufReader, Read, BufRead};

use std::net::UdpSocket;
use std::time::Duration;

const MAX_PACKET_SIZE: usize = 1400;
const HEADER_SIZE: usize = 20;
const MAX_DATA_SIZE: usize = MAX_PACKET_SIZE - HEADER_SIZE;


pub fn main_thread_sender(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    _ssrc_receiver: u32,
) {
    let receiver_rtp_addr = *rtp_transport.remote_addr();
    
    println!("[SENDER] RTP: {} -> {}", rtp_transport, receiver_rtp_addr);
    println!("[SENDER] RTCP: {}", rtcp_transport);
    
    // Extract sockets from transports
    let rtp_socket = rtp_transport.socket().try_clone()
        .expect("Failed to clone RTP socket");
    let rtcp_socket = rtcp_transport.socket().try_clone()
        .expect("Failed to clone RTCP socket");
    
    // Create shared latest available frame buffer with RwLock
    let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
    
    // Create channel for encoded frames from encoding_thread to sending_thread
    let (tx, rx) = mpsc::sync_channel(0);
    
    // Create channel for messages from sending_thread to encoding_thread
    let (ready_tx, ready_rx) = mpsc::sync_channel(0);
    
    // Create channel for PLI requests from RTCP listener to encoding thread
    let (pli_tx, pli_rx) = mpsc::channel();
    
    // Create capture thread
    let buffer_clone = Arc::clone(&buffer);
    let capture_handle = thread::Builder::new()
        .name("capture-thread".to_string())
        .spawn(move || {
            capture_loop(buffer_clone);
        })
        .expect("Failed to spawn capture thread");
    
    // Create RTCP listener thread (receives PLI from receiver)
    let rtcp_listener_handle = thread::Builder::new()
        .name("rtcp-listener-thread".to_string())
        .spawn(move || {
            rtcp_listener_loop(rtcp_socket, pli_tx, ssrc_sender);
        })
        .expect("Failed to spawn RTCP listener thread");
    
    // Create encoding thread
    let buffer_clone = Arc::clone(&buffer);
    let encoding_handle = thread::Builder::new()
        .name("encoding-thread".to_string())
        .spawn(move || {
            encoding_loop(buffer_clone, tx, ready_rx, pli_rx);
        })
        .expect("Failed to spawn encoding thread");
    
    // Create sending thread
    let sending_handle = thread::Builder::new()
        .name("sending-thread".to_string())
        .spawn(move || {
            sending_loop(rx, ready_tx, rtp_socket, receiver_rtp_addr);
        })
        .expect("Failed to spawn sending thread");
    
    // Join threads
    capture_handle.join().ok();
    rtcp_listener_handle.join().ok();
    encoding_handle.join().ok();
    sending_handle.join().ok();
}


pub fn main_thread_receiver(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
) {
    let sender_rtcp_addr = *rtcp_transport.remote_addr();
    
    println!("[RECEIVER] RTP: {}", rtp_transport);
    println!("[RECEIVER] RTCP: {} -> {}", rtcp_transport, sender_rtcp_addr);
    
    // Extract sockets from transports
    let rtp_socket = rtp_transport.socket().try_clone()
        .expect("Failed to clone RTP socket");
    let rtcp_socket = rtcp_transport.socket().try_clone()
        .expect("Failed to clone RTCP socket");
    
    // Request initial keyframe immediately upon starting
    println!("[RECEIVER] Requesting initial keyframe from sender");
    let pli_packet = Rtcp::nuevo_pli(ssrc_receiver, ssrc_sender);
    rtcp_socket.send_to(&pli_packet.a_bytes(), sender_rtcp_addr)
        .expect("Failed to send initial PLI request");
    
    // Clone socket for RTCP sender thread
    let rtcp_socket_clone = rtcp_socket.try_clone()
        .expect("Failed to clone RTCP socket");
    
    // Create channels
    let (tx, rx) = mpsc::sync_channel(0);
    let (tx1, rx1) = mpsc::sync_channel(0);
    let (pli_request_tx, pli_request_rx) = mpsc::channel::<()>();
    
    // Create RTCP sender thread (sends PLI to sender)
    let rtcp_sender_handle = thread::spawn(move || {
        rtcp_sender_loop(rtcp_socket_clone, pli_request_rx, sender_rtcp_addr, ssrc_receiver, ssrc_sender);
    });
    
    // Create receiving thread
    let receiving_handle = thread::spawn(move || {
        receiving_loop(rtp_socket, tx);
    });
    
    // Create decoding thread
    let decoding_handle = thread::spawn(move || {
        decoding_loop(rx, tx1, pli_request_tx);
    });
    
    // Display loop runs on main thread
    displaying_loop(rx1);
    
    rtcp_sender_handle.join().ok();
    receiving_handle.join().ok();
    decoding_handle.join().ok();
}


// RTCP listener thread - receives PLI requests and forwards to encoder
pub fn rtcp_listener_loop(
    socket: UdpSocket,
    pli_sender: Sender<()>,
    local_ssrc: u32,
) {
    socket.set_read_timeout(Some(Duration::from_millis(100)))
        .expect("Failed to set RTCP socket timeout");
    
    println!("[RTCP-LISTENER] Started, listening for PLI requests");
    
    loop {
        let mut buf = [0u8; 1500];
        
        match socket.recv_from(&mut buf) {
            Ok((size, src_addr)) => {
                // Try to parse RTCP packet
                match Rtcp::desde_bytes(&buf[..size]) {
                    Ok(rtcp) => {
                        if rtcp.es_pli() {
                            // Verify this PLI is for us
                            if let Some(ssrc_media) = rtcp.ssrc_media {
                                if ssrc_media == local_ssrc {
                                    println!("[RTCP-LISTENER] Received PLI request from {} for SSRC {:x}", 
                                        src_addr, ssrc_media);
                                    
                                    // Notify encoder to generate keyframe
                                    if let Err(e) = pli_sender.send(()) {
                                        eprintln!("[RTCP-LISTENER] Failed to send PLI notification: {}", e);
                                        break;
                                    }
                                } else {
                                    println!("[RTCP-LISTENER] PLI for different SSRC {:x}, ignoring", ssrc_media);
                                }
                            }
                        } else if rtcp.es_bye() {
                            println!("[RTCP-LISTENER] Received BYE from {}", src_addr);
                            // Could handle cleanup here
                        }
                    }
                    Err(e) => {
                        eprintln!("[RTCP-LISTENER] Failed to parse RTCP packet: {}", e);
                    }
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Timeout - this is normal, continue listening
                continue;
            }
            Err(e) => {
                eprintln!("[RTCP-LISTENER] Socket error: {}", e);
                break;
            }
        }
    }
    
    println!("[RTCP-LISTENER] Thread terminated");
}


// RTCP sender thread - sends PLI requests when notified by decoder
pub fn rtcp_sender_loop(
    socket: UdpSocket,
    pli_receiver: Receiver<()>,
    remote_rtcp_addr: SocketAddr,
    local_ssrc: u32,
    remote_ssrc: u32,
) {
    println!("[RTCP-SENDER] Started, will send PLI to {}", remote_rtcp_addr);
    
    loop {
        match pli_receiver.recv() {
            Ok(()) => {
                // Decoder requested a keyframe via PLI
                println!("[RTCP-SENDER] Decoder requested keyframe, sending PLI to {}", remote_rtcp_addr);
                
                let pli_packet = Rtcp::nuevo_pli(local_ssrc, remote_ssrc);
                let pli_bytes = pli_packet.a_bytes();
                
                match socket.send_to(&pli_bytes, remote_rtcp_addr) {
                    Ok(bytes_sent) => {
                        println!("[RTCP-SENDER] Sent PLI ({} bytes)", bytes_sent);
                    }
                    Err(e) => {
                        eprintln!("[RTCP-SENDER] Failed to send PLI: {}", e);
                    }
                }
            }
            Err(e) => {
                eprintln!("[RTCP-SENDER] Channel error: {}", e);
                break;
            }
        }
    }
    
    println!("[RTCP-SENDER] Thread terminated");
}


// Capture loop - constantly updates buffer with latest frame
pub fn capture_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>) {
    let mut source = opencvsource::OpencvSource::new(0)
        .expect("no se pudo abrir la camara");
    
    loop {
        let nuevo_frame = source.next_frame()
            .expect("no se pudo conseguir un nuevo frame");
        
        let mut writer = buffer.write()
            .expect("hubo un error al tratar de obtener el lock");
        *writer = Some(nuevo_frame);
    }
}


pub fn encoding_loop(
    buffer: Arc<RwLock<Option<FrameRgb8>>>,
    sender: SyncSender<EncodedFrame>,
    receiver: Receiver<SendingMessages>,
    pli_receiver: Receiver<()>,
) {
    let mut encoder = H264Encoder::new()
        .expect("No se pudo crear el encoder");
    
    loop {
        println!("[ENCODING] Starting loop iteration");
        
        // Check for PLI requests (non-blocking)
        match pli_receiver.try_recv() {
            Ok(()) => {
                println!("[ENCODING] PLI received via RTCP, forcing keyframe");
                encoder.force_intra_frame();
            }
            Err(mpsc::TryRecvError::Empty) => {
                // No PLI pending, continue normally
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                eprintln!("[ENCODING] PLI channel disconnected");
                break;
            }
        }
        
        let encoded = {
            let reader = buffer.read()
                .expect("no se pudo adquirir el frame actual para leer");
            
            match reader.as_ref() {
                Some(frame) => {
                    println!("[ENCODING] Encoding frame");
                    encoder.encode(frame)
                        .expect("Failed to encode frame")
                },
                None => {
                    println!("[ENCODING] No frame available yet");
                    drop(reader);
                    continue;
                }
            }
        };
        
        println!("[ENCODING] Sending encoded frame to sending thread");
        if let Err(e) = sender.send(encoded) {
            eprintln!("Failed to send encoded frame: {}", e);
            break;
        }
        
        println!("[ENCODING] Waiting for response from sending thread");
        match receiver.recv() {
            Ok(SendingMessages::Ok) => {
                println!("[ENCODING] Got Ok, continuing");
                continue;
            },
            Ok(SendingMessages::Fin) => {
                println!("[ENCODING] Got Fin");
                break;
            }, 
            Err(_) => {
                println!("No pude recibir de sending_loop");
                break;
            }
        }
    }
}


pub fn sending_loop(
    receiver: Receiver<EncodedFrame>,
    sender: SyncSender<SendingMessages>,
    socket: UdpSocket,
    receiver_addr: std::net::SocketAddr,
) {
    let mut packetizer = H264RtpPacketizer::new(1400, 96);
    let mut timestamp: u32 = 0;
    const TIMESTAMP_INCREMENT: u32 = 3000;

    loop {
        println!("[SENDING] Waiting to receive encoded frame from encoding thread");
        let encoded_result = receiver.recv();
        
        match encoded_result {
            Ok(encoded_frame) => {
                println!("[SENDING] Received encoded frame");

                let (width, height) = encoded_frame.dimensions;
                let data = &encoded_frame.data;
                
                let rtp_packets = packetizer.packetize(data, timestamp);
                
                println!("[SENDER] Sending frame ({}x{}, {} bytes, {} RTP packets)",
                    width, height, data.len(), rtp_packets.len());

                for packet in &rtp_packets {
                    socket.send_to(packet.as_ref(), receiver_addr)
                        .expect("Failed to send packet");
                }

                timestamp = timestamp.wrapping_add(TIMESTAMP_INCREMENT);
                
                println!("[SENDING] Sending Ok back to encoding thread");
                sender.send(SendingMessages::Ok)
                    .expect("Failed to send Ok");
                println!("[SENDING] Ok sent");
            }
            Err(e) => {
                eprintln!("Encoding failed: {:?}", e);
                break;
            }
        }
    }
}


pub fn receiving_loop(
    socket: UdpSocket,
    sender: SyncSender<Option<EncodedFrame>>,
) {
    socket.set_read_timeout(Some(Duration::from_millis(100)))
        .expect("Failed to set timeout");
    
    let mut current_timestamp: Option<u32> = None;
    let mut frame_nals: Vec<Vec<u8>> = Vec::new();
    let mut fu_buffer: Vec<u8> = Vec::new();
    let mut last_sequence: Option<u16> = None;

    loop {
        let mut buf = [0u8; 2000];
        
        match socket.recv_from(&mut buf) {
            Ok((size, _)) => {
                let Some(rtp_info) = rtp::h264rtp_packetizer::parse_rtp_packet(&buf[..size]) else {
                    eprintln!("Failed to parse RTP packet");
                    continue;
                };

                // Check for packet loss
                if let Some(last_seq) = last_sequence {
                    let expected_seq = last_seq.wrapping_add(1);
                    if rtp_info.sequence_number != expected_seq {
                        println!("[RECEIVER] Packet loss detected (expected seq {}, got {})",
                            expected_seq, rtp_info.sequence_number);
                        
                        // Reset state
                        current_timestamp = None;
                        frame_nals.clear();
                        fu_buffer.clear();
                    }
                }
                last_sequence = Some(rtp_info.sequence_number);

                // New frame?
                if current_timestamp.is_none() || current_timestamp.unwrap() != rtp_info.timestamp {
                    if !frame_nals.is_empty() {
                        println!("[RECEIVER] Incomplete frame discarded, moving to new frame");
                    }
                    
                    current_timestamp = Some(rtp_info.timestamp);
                    frame_nals.clear();
                    fu_buffer.clear();
                }

                // Handle different NAL unit types
                let nal_type = rtp_info.payload[0] & 0x1F;
                
                match nal_type {
                    1..=23 => {
                        // Single NAL unit
                        frame_nals.push(rtp_info.payload);
                    }
                    24 => {
                        // STAP-A - multiple NAL units
                        let nals = rtp::h264rtp_packetizer::depacketize_rtp_payload(&rtp_info.payload);
                        frame_nals.extend(nals);
                    }
                    28 => {
                        // FU-A - fragment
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

                // Complete frame?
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
            Err(_e) => {
                // Timeout is expected
                continue;
            }
        }
    }
}


pub fn decoding_loop(
    receiver: Receiver<Option<EncodedFrame>>,
    sender: SyncSender<FrameRgb8>,
    pli_requester: Sender<()>,
) {
    let mut decoder = decodedframeiterator::H264Decoder::new()
        .expect("no se pudo crear el decoder");
    
    let mut contador_errores_seguidos = 0;
    loop {
        let encoded_option = receiver.recv()
            .expect("no se pudo leer del channel recv->decoder");
        
        match encoded_option {
            Some(encoded_frame) => {
                match decoder.decode(&encoded_frame) {
                    Ok(Some(frame)) => {contador_errores_seguidos = 0;
                        sender.send(frame).expect("no se pudo usar el canal");
                    },
                    _ => {
                        contador_errores_seguidos += 1;
                        if contador_errores_seguidos >= 10{
                            decoder.reset_decoder();
                            contador_errores_seguidos = 0;
                        }
                        println!("[DECODER] Error decoding frame, requesting keyframe via RTCP");
                        pli_requester.send(()).ok();
                        continue;
                    },
                }
            }
            None => {
                eprintln!("[DECODER] recv yielded nothing");
                continue;
            }
        }
    }
}


pub fn displaying_loop(receiver: Receiver<FrameRgb8>) {
    println!("Starting H.264 receiver with OpenCV display...");
    
    let window_name = "H.264 Video Stream";
    highgui::named_window(window_name, highgui::WINDOW_AUTOSIZE)
        .expect("god only knows");
    
    loop {
        let frame = receiver.recv()
            .expect("no se pudo sacar un frame correctamente del channel");
        frame.display_opencv(&window_name);
        
        let key = highgui::wait_key(1)
            .expect("dios sabe que paso aca");
        if key == 27 { // ESC
            println!("ESC pressed - stopping receiver");
            break;
        }
    }
    
    highgui::destroy_all_windows()
        .expect("Hubo un problema al cerrar la ventana");
}

pub fn main_thread_receiver_with_ui(
    rtp_transport: IceTransport,
    rtcp_transport: IceTransport,
    ssrc_sender: u32,
    ssrc_receiver: u32,
    ui_sender: Sender<FrameRgb8>,
) {
    let sender_rtcp_addr = *rtcp_transport.remote_addr();
    
    println!("[RECEIVER-UI] RTP: {}", rtp_transport);
    println!("[RECEIVER-UI] RTCP: {} -> {}", rtcp_transport, sender_rtcp_addr);

    let rtp_socket = rtp_transport.socket().try_clone()
        .expect("Failed to clone RTP socket");
    let rtcp_socket = rtcp_transport.socket().try_clone()
        .expect("Failed to clone RTCP socket");

    println!("[RECEIVER-UI] Requesting initial keyframe from sender");
    let pli_packet = Rtcp::nuevo_pli(ssrc_receiver, ssrc_sender);
    rtcp_socket.send_to(&pli_packet.a_bytes(), sender_rtcp_addr)
        .expect("Failed to send initial PLI request");

    let rtcp_socket_clone = rtcp_socket.try_clone()
        .expect("Failed to clone RTCP socket");

    let (tx, rx) = mpsc::sync_channel(0);
    let (tx1, rx1) = mpsc::sync_channel(0);
    let (pli_request_tx, pli_request_rx) = mpsc::channel::<()>();

    let rtcp_sender_handle = thread::spawn(move || {
        rtcp_sender_loop(rtcp_socket_clone, pli_request_rx, sender_rtcp_addr, ssrc_receiver, ssrc_sender);
    });

    let receiving_handle = thread::spawn(move || {
        receiving_loop(rtp_socket, tx);
    });

    let decoding_handle = thread::spawn(move || {
        decoding_loop(rx, tx1, pli_request_tx);
    });

    displaying_loop_ui(rx1, ui_sender);
    
    rtcp_sender_handle.join().ok();
    receiving_handle.join().ok();
    decoding_handle.join().ok();
}


pub fn displaying_loop_ui(receiver: Receiver<FrameRgb8>, ui_sender: Sender<FrameRgb8>) {
    println!("[DISPLAY-UI] Starting frame display loop for UI...");
    
    loop {
        match receiver.recv() {
            Ok(frame) => {
                // Enviar frame a la interfaz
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

pub enum SendingMessages {
    Ok,
    Fin,
}