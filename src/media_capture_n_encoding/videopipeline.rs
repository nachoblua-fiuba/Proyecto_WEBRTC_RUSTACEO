use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8,FrameRgb8};
use super::{decodedframeiterator, framergb8, opencvsource};


use crate:: media_capture_n_encoding::opencvsource::OpencvSource;
use crate::rtp;
use crate::rtp::h264rtp_packetizer::H264RtpPacketizer;
use std::net::TcpStream;
use std::sync::{Arc, RwLock};
use std::thread;
use std::sync::mpsc::{self, Receiver, SyncSender};

use std::net::{SocketAddr,TcpListener};

use std::io::Write;

use super::decodedframeiterator::{DecodeFrame,H264Decoder};

use opencv::highgui;

use std::io::{BufReader,Read,BufRead};

use std::net::UdpSocket;
use std::time::Duration;
const MAX_PACKET_SIZE: usize = 1400; // Safe MTU size
const HEADER_SIZE: usize = 20; // frame_id(4) + frag_idx(2) + total_frags(2) + width(4) + height(4) + frame_size(4)
const MAX_DATA_SIZE: usize = MAX_PACKET_SIZE - HEADER_SIZE;


pub fn main_thread_sender(local_addr: &str, receiver_addr: &str) {
    // Parse addresses
    let receiver_addr: SocketAddr = receiver_addr.parse()
        .expect("Invalid receiver address");
    
    // Create sending socket
    let send_socket = UdpSocket::bind(local_addr)
        .expect("Failed to bind sending socket");
    
    println!("[SENDER] Bound to {}, sending to {}", local_addr, receiver_addr);
    
    // Create shared latest available frame buffer with RwLock - start with None
    let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
    
    // Create channel for encoded frames from encoding_thread to sending_thread
    let (tx, rx) = mpsc::sync_channel(0);
    
    // Create channel for messages from sending_thread to encoding_thread
    let (ready_tx, ready_rx) = mpsc::sync_channel(0);
    
    // Create capture thread
    let buffer_clone = Arc::clone(&buffer);
    let capture_handle = thread::Builder::new()
    .name("capture-thread".to_string())
    .spawn(move || {
        capture_loop(buffer_clone);
    })
    .expect("Failed to spawn capture thread");
    
    // Create encoding thread
    let buffer_clone = Arc::clone(&buffer);
    let encoding_handle = thread::Builder::new()
    .name("encoding-thread".to_string())
    .spawn(move || {
        encoding_loop(buffer_clone, tx, ready_rx);
    })
    .expect("Failed to spawn encoding thread");
    
    // Create sending thread
    let sending_handle = thread::Builder::new()
    .name("sending-thread".to_string())
    .spawn(move || {
        sending_loop(rx, ready_tx, send_socket, receiver_addr);
    })
    .expect("Failed to spawn sending thread");
    
    // Optionally join threads or let them run
    capture_handle.join().ok();
    encoding_handle.join().ok();
    sending_handle.join().ok();
}


pub fn main_thread_receiver(receive_addr: &str, control_addr: &str, sender_addr: &str) {
    // Parse addresses
    let sender_addr: SocketAddr = sender_addr.parse()
        .expect("Invalid sender address");
    
    // Create receiving socket (for data)
    let receive_socket = UdpSocket::bind(receive_addr)
        .expect("Failed to bind receiving socket");
    
    // Create control socket (for sending keyframe requests)
    let control_socket = UdpSocket::bind(control_addr)
        .expect("Failed to bind control socket");
    
    // Clone control socket for decoding thread
    let control_socket_clone = control_socket.try_clone()
        .expect("Failed to clone control socket");
    
    println!("[RECEIVER] Receiving on {}, control on {}, sender at {}", 
             receive_addr, control_addr, sender_addr);
    
    // Request initial keyframe immediately upon starting
    println!("[RECEIVER] Requesting initial keyframe from sender");
    let keyframe_request = [0xFFu8];
    control_socket.send_to(&keyframe_request, sender_addr)
        .expect("Failed to send initial keyframe request");
    
    // Create channels
    let (tx, rx) = mpsc::sync_channel(0);
    let (tx1, rx1) = mpsc::sync_channel(0);
    let (decoder_tx, decoder_rx) = mpsc::channel::<SendingMessages>();
    
    // Create receiving thread
    let receiving_handle = thread::spawn(move || {
        receiving_loop(receive_socket, tx, control_socket, sender_addr, decoder_rx);
    });
    
    // Create decoding thread
    let decoding_handle = thread::spawn(move || {
        decoding_loop(rx, tx1, decoder_tx, control_socket_clone, sender_addr);
    });
    
    // Display loop runs on main thread
    displaying_loop(rx1);
    
    receiving_handle.join().ok();
    decoding_handle.join().ok();
}


// Se encarga de constantemente updatear el buffer de ultimo frame con el ultimo frame disponible
pub fn capture_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>) {
    let mut source = opencvsource::OpencvSource::new(0)
        .expect("no se pudo abrir la camara");
    
    loop {
        let nuevo_frame = source.next_frame()
            .expect("no se pudo conseguir un nuevo frame");
        
        let mut writer = buffer.write()
            .expect("hubo un error al tratar de obtener el lock");
        *writer = Some(nuevo_frame);
        //println!("[CAPUTRE_THREAD] pude sobreescribir el frame buffer");
    }
}


#[derive(Debug)]
pub enum ControlMessage {
    RequestKeyframe,
}

pub fn encoding_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>, sender: SyncSender<EncodedFrame>, receiver: Receiver<SendingMessages>) {
    let mut encoder = H264Encoder::new()
        .expect("No se pudo crear el encoder");
    
    loop {
        println!("[ENCODING] Starting loop iteration");
        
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
        match receiver.recv(){
            Ok(SendingMessages::Ok) => {
                println!("[ENCODING] Got Ok, continuing");
                continue;
            },
            Ok(SendingMessages::NewKeyframe) => {
                println!("[ENCODING] Got NewKeyframe request");
                encoder.force_intra_frame();
                continue;
            },
            Ok(SendingMessages::Fin) => {
                println!("[ENCODING] Got Fin");
                break;
            }, 
            Err(_) => {
                println!("No pude recivir de sending_loop");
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
    socket.set_read_timeout(Some(Duration::from_millis(10)))
        .expect("Failed to set timeout");
    
    let mut packetizer = H264RtpPacketizer::new(1400, 96);
    let mut timestamp: u32 = 0;
    const TIMESTAMP_INCREMENT: u32 = 3000; // en teoria deberia manejarse con un clock de 90kHz, de momento como no teremos framerate fijo, timestamps sirven mas que nada para diferenciar frames y ordenarlos

    loop {
        println!("[SENDING] Starting loop iteration, checking for keyframe requests");
        
        // Checkeo por mensajes de control, (reemplazar por RTCP mas adelante)
        let mut buf = [0u8; 64];
        if let Ok((size, _)) = socket.recv_from(&mut buf) {
            if size > 0 && buf[0] == 0xFF {
                println!("[SENDER] Keyframe requested by receiver");
                println!("[SENDING] Sending NewKeyframe message to encoder");
                receiver.recv().ok(); //Descartamos frame actual (necesitamos un keyframe)
                sender.send(SendingMessages::NewKeyframe)
                    .expect("Failed to send NewKeyframe");
                println!("[SENDING] NewKeyframe message sent, continuing to next frame");
                continue;
            }
        }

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
    control_socket: UdpSocket,
    sender_addr: std::net::SocketAddr,
    decoder_receiver: mpsc::Receiver<SendingMessages>,
) {
    socket.set_read_timeout(Some(Duration::from_millis(100)))
        .expect("Failed to set timeout");
    
    let mut current_timestamp: Option<u32> = None;
    let mut frame_nals: Vec<Vec<u8>> = Vec::new();
    let mut fu_buffer: Vec<u8> = Vec::new(); // Para poder reensamblar fragmentacion FU-A
    let mut last_sequence: Option<u16> = None;

    loop {
        match decoder_receiver.try_recv() {
            Ok(SendingMessages::NewKeyframe) => {
                println!("[RECEIVER] Decoder requested keyframe");
                let keyframe_request = [0xFFu8];
                control_socket.send_to(&keyframe_request, sender_addr).ok();
                current_timestamp = None;
                frame_nals.clear();
                fu_buffer.clear();
            }
            _ => {}
        }
        
        let mut buf = [0u8; 2000]; // buffer para paquetes RTP
        
        match socket.recv_from(&mut buf) {
            Ok((size, _)) => {
                let Some(rtp_info) = rtp::h264rtp_packetizer::parse_rtp_packet(&buf[..size]) else {
                    eprintln!("Failed to parse RTP packet");
                    continue;
                };

                // verificamos si hay paquetes perdidos
                if let Some(last_seq) = last_sequence {
                    let expected_seq = last_seq.wrapping_add(1);
                    if rtp_info.sequence_number != expected_seq {
                        println!("[RECEIVER] Packet loss detected (expected seq {}, got {})",
                            expected_seq, rtp_info.sequence_number);
                        
                        let keyframe_request = [0xFFu8];
                        control_socket.send_to(&keyframe_request, sender_addr).ok();
                        
                        // Reseteamos el estado y estamos listos para procesar nuevos frames
                        current_timestamp = None;
                        frame_nals.clear();
                        fu_buffer.clear();
                        //continue;
                    }
                }
                last_sequence = Some(rtp_info.sequence_number);

                // Es un nuevo frame?
                if current_timestamp.is_none() || current_timestamp.unwrap() != rtp_info.timestamp {
                    // Nuevo frame, descartamos el incompleto previo
                    if !frame_nals.is_empty() {
                        println!("[RECEIVER] Incomplete frame discarded, moving to new frame");
                    }
                    
                    current_timestamp = Some(rtp_info.timestamp);
                    frame_nals.clear();
                    fu_buffer.clear();
                }

                // manejar los distintos tipos de NAL units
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
                            // Start of fragmented NAL
                            fu_buffer.clear();
                            let fu_indicator = rtp_info.payload[0];
                            let nri = (fu_indicator >> 5) & 0x03;
                            let reconstructed_header = (nri << 5) | nal_type;
                            fu_buffer.push(reconstructed_header);
                            fu_buffer.extend_from_slice(&rtp_info.payload[2..]);
                        } else {
                            // Continuation or end
                            fu_buffer.extend_from_slice(&rtp_info.payload[2..]);
                        }
                        
                        if end {
                            // End of fragmented NAL
                            frame_nals.push(fu_buffer.clone());
                            fu_buffer.clear();
                        }
                    }
                    _ => {
                        eprintln!("Unknown NAL type: {}", nal_type);
                    }
                }

                // Frame completo???
                if rtp_info.marker {
                    let mut frame_data = Vec::new();
                    for nal in &frame_nals {
                        frame_data.extend_from_slice(&[0x00, 0x00, 0x01]);
                        frame_data.extend_from_slice(nal);
                    }
                    

                    println!("[RECEIVER] Received complete frame ({} NALs, {} bytes total)",//, encoded data: {:?}",
                        frame_nals.len(), frame_data.len());//, frame_data);

                    sender.send(Some(EncodedFrame {
                        data: frame_data,
                        dimensions: (1920, 1080), // vemos si es necesario, se puede negociar por SDP quizas
                    })).ok();

                    current_timestamp = None;
                    frame_nals.clear();
                }
            }
            Err(_e) => {
                // Timeout is expected due to short timeout for checking decoder messages
                if current_timestamp.is_some() {
                    // Only log and request keyframe if we had an incomplete frame for too long
                    // This prevents spamming on normal timeouts
                }
            }
        }
    }
}

pub fn decoding_loop(
    receiver: Receiver<Option<EncodedFrame>>, 
    sender: SyncSender<FrameRgb8>,
    keyframe_requester: mpsc::Sender<SendingMessages>,
    _control_socket: UdpSocket,
    _sender_addr: std::net::SocketAddr,
){
    let mut decoder = decodedframeiterator::H264Decoder::new().expect("no se pudo crear el decoder");
    loop{
        let encoded_option = receiver.recv().expect("no se pudo leer del channel recv->decoder");
        match encoded_option {
            Some(encoded_frame) => {
                match decoder.decode(&encoded_frame){
                    Ok(Some(frame)) => {sender.send(frame).expect("no se pudo usar el canal");},
                    _ => {
                        println!("[DECODER] Error decoding frame, requesting keyframe");
                        keyframe_requester.send(SendingMessages::NewKeyframe).ok();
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

pub fn displaying_loop(receiver: Receiver<FrameRgb8>){
    println!("Starting H.264 receiver with OpenCV display...");
    
    let window_name = "H.264 Video Stream";
    highgui::named_window(window_name, highgui::WINDOW_AUTOSIZE).expect("god only knows");
    loop{
        let frame =  receiver.recv().expect("no se pudo sacar un frame correctamente del channel");
        frame.display_opencv(&window_name);
        let key = highgui::wait_key(1).expect("dios sabe que paso aca");
                if key == 27 { // ESC
                    println!("ESC pressed - stopping receiver");
                    break;
                }
    }
    highgui::destroy_all_windows().expect("Hubo un problema al cerrar la ventana");

}
pub enum SendingMessages{
    Ok,
    NewKeyframe,
    Fin,
}
