use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8,FrameRgb8};
use super::{decodedframeiterator, framergb8, opencvsource};


use crate:: media_capture_n_encoding::opencvsource::OpencvSource;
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
    
    println!("[RECEIVER] Receiving on {}, control on {}, sender at {}", 
             receive_addr, control_addr, sender_addr);
    
    // Create channels
    let (tx, rx) = mpsc::sync_channel(0);
    let (tx1, rx1) = mpsc::sync_channel(0);
    
    // Create receiving thread
    let receiving_handle = thread::spawn(move || {
        receiving_loop(receive_socket, tx, control_socket, sender_addr);
    });
    
    // Create decoding thread
    let decoding_handle = thread::spawn(move || {
        decoding_loop(rx, tx1);
    });
    
    // Display loop runs on main thread
    displaying_loop(rx1);
    
    receiving_handle.join().ok();
    decoding_handle.join().ok();
}


// Se encarga de constantemente updatear el buffer de ultimo frame con el ultimo frame disponible
pub fn capture_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>) {
    let mut source = opencvsource::OpencvSource::new(1)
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

// Updated encoding loop to wait for valid frames
// pub fn encoding_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>, sender: SyncSender<EncodedFrame>, receiver: Receiver<SendingMessages>) {
//     let mut encoder = H264Encoder::new()
//         .expect("No se pudo crear el encoder");
    
//     loop {
//         let encoded = {
//             let reader = buffer.read()
//                 .expect("no se pudo adquirir el frame actual para leer");
            
//             // Wait until we have a valid frame
//             match reader.as_ref() {
//                 Some(frame) => encoder.encode(frame)
//                     .expect("Failed to encode frame"),
//                 None => {
//                     // Release lock and wait a bit before trying again
//                     drop(reader);
//                     //std::thread::sleep(std::time::Duration::from_millis(10));
//                     continue;
//                 }
//             }
//         };
        
//         //println!("[ENCODING_THREAD] pude codificar un frame, por enviarlo"); WORKS
//         //std::thread::sleep(Duration::from_micros(10)); WORKS
//         //std::thread::yield_now(); WORKS
//         //std::hint::black_box(()); DOESNT WORK
//         //fence(Ordering::SeqCst); DOESNT WORK
//         if let Err(e) = sender.send(encoded) {
//             eprintln!("Failed to send encoded frame: {}", e);
//             break;
//         }
//         match receiver.recv(){
//             Ok(SendingMessages::Ok) => continue,
//             Ok(SendingMessages::NewKeyframe) => {encoder.force_intra_frame();continue;},
//             Ok(SendingMessages::Fin) => break, 
//             Err(_) => {println!("No pude recivir de sending_loop")}
//         }
//     }
// }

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
            
            // Wait until we have a valid frame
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
    socket.set_read_timeout(Some(Duration::from_millis(10))).expect("Failed to set timeout");
    
    let mut frame_id: u32 = 0;
    let mut force_keyframe = false;

    loop {
        println!("[SENDING] Starting loop iteration, checking for keyframe requests");
        
        // Check for control messages (non-blocking)
        let mut buf = [0u8; 64];
        if let Ok((size, _)) = socket.recv_from(&mut buf) {
            if size > 0 && buf[0] == 0xFF {
                println!("[SENDER] Keyframe requested by receiver");
                force_keyframe = true;
            }
        }

        println!("[SENDING] Waiting to receive encoded frame from encoding thread");
        let encoded_result = receiver.recv();
        match encoded_result {
            Ok(mut encoded_frame) => {
                println!("[SENDING] Received encoded frame");
                
                if force_keyframe {
                    println!("[SENDING] Sending NewKeyframe message to encoder");
                    sender.send(SendingMessages::NewKeyframe).expect("Failed to send NewKeyframe");
                    force_keyframe = false;
                    println!("[SENDING] NewKeyframe message sent, continuing to next frame");
                    continue; // Don't send this frame, wait for the keyframe
                }

                let (width, height) = encoded_frame.dimensions();
                let data = encoded_frame.data();
                let frame_size = data.len();
                
                let total_fragments = ((frame_size + MAX_DATA_SIZE - 1) / MAX_DATA_SIZE) as u16;
                
                println!("[SENDER] Sending frame {} ({}x{}, {} bytes, {} fragments)",
                    frame_id, width, height, frame_size, total_fragments);

                // Send each fragment
                for frag_idx in 0..total_fragments {
                    let start = (frag_idx as usize) * MAX_DATA_SIZE;
                    let end = std::cmp::min(start + MAX_DATA_SIZE, frame_size);
                    let fragment_data = &data[start..end];

                    let mut packet = Vec::with_capacity(HEADER_SIZE + fragment_data.len());
                    packet.extend_from_slice(&frame_id.to_be_bytes());
                    packet.extend_from_slice(&frag_idx.to_be_bytes());
                    packet.extend_from_slice(&total_fragments.to_be_bytes());
                    packet.extend_from_slice(&(width as u32).to_be_bytes());
                    packet.extend_from_slice(&(height as u32).to_be_bytes());
                    packet.extend_from_slice(&(frame_size as u32).to_be_bytes());
                    packet.extend_from_slice(fragment_data);

                    socket.send_to(&packet, receiver_addr).expect("Failed to send packet");
                }

                frame_id = frame_id.wrapping_add(1);
                println!("[SENDING] Sending Ok back to encoding thread");
                sender.send(SendingMessages::Ok).expect("Failed to send Ok");
                println!("[SENDING] Ok sent");
            }
            Err(e) => {
                eprintln!("Encoding failed: {:?}", e);
                break;
            }
        }
    }
}

// pub fn sending_loop(
//     receiver: Receiver<EncodedFrame>,
//     sender: SyncSender<SendingMessages>,
//     socket: UdpSocket,
//     receiver_addr: std::net::SocketAddr,
// ) {
//     socket.set_read_timeout(Some(Duration::from_millis(10))).expect("Failed to set timeout");
    
//     let mut frame_id: u32 = 0;
//     let mut force_keyframe = false;

//     loop {
//         // Check for control messages (non-blocking)
//         let mut buf = [0u8; 64];
//         if let Ok((size, _)) = socket.recv_from(&mut buf) {
//             if size > 0 && buf[0] == 0xFF { // Keyframe request marker
//                 println!("[SENDER] Keyframe requested by receiver");

//                 force_keyframe = true;
//             }
//         }

//         let encoded_result = receiver.recv();
//         match encoded_result {
//             Ok(mut encoded_frame) => {
//                 // If keyframe was requested, signal encoder (you'd need to handle this in encoder)
//                 if force_keyframe {
//                     // This is where you'd request a keyframe from your encoder
//                     // For now, we just reset the flag and continue
//                     sender.send(SendingMessages::NewKeyframe);
//                     force_keyframe = false;
//                 }

//                 let (width, height) = encoded_frame.dimensions();
//                 let data = encoded_frame.data();
//                 let frame_size = data.len();
                
//                 // Calculate number of fragments needed
//                 let total_fragments = ((frame_size + MAX_DATA_SIZE - 1) / MAX_DATA_SIZE) as u16;
                
//                 println!("[SENDER] Sending frame {} ({}x{}, {} bytes, {} fragments)",
//                     frame_id, width, height, frame_size, total_fragments);

//                 // Send each fragment
//                 for frag_idx in 0..total_fragments {
//                     let start = (frag_idx as usize) * MAX_DATA_SIZE;
//                     let end = std::cmp::min(start + MAX_DATA_SIZE, frame_size);
//                     let fragment_data = &data[start..end];

//                     // Build packet: [frame_id(4)][frag_idx(2)][total_frags(2)][width(4)][height(4)][frame_size(4)][data]
//                     let mut packet = Vec::with_capacity(HEADER_SIZE + fragment_data.len());
//                     packet.extend_from_slice(&frame_id.to_be_bytes());
//                     packet.extend_from_slice(&frag_idx.to_be_bytes());
//                     packet.extend_from_slice(&total_fragments.to_be_bytes());
//                     packet.extend_from_slice(&(width as u32).to_be_bytes());
//                     packet.extend_from_slice(&(height as u32).to_be_bytes());
//                     packet.extend_from_slice(&(frame_size as u32).to_be_bytes());
//                     packet.extend_from_slice(fragment_data);

//                     socket.send_to(&packet, receiver_addr).expect("Failed to send packet");
//                 }

//                 frame_id = frame_id.wrapping_add(1);
//                 sender.send(SendingMessages::Ok).ok();
//             }
//             Err(e) => {
//                 eprintln!("Encoding failed: {:?}", e);
//                 break;
//             }
//         }
//     }
// }

pub fn receiving_loop(
    socket: UdpSocket,
    sender: SyncSender<Option<EncodedFrame>>,
    control_socket: UdpSocket,
    sender_addr: std::net::SocketAddr,
) {
    socket.set_read_timeout(Some(Duration::from_secs(5))).expect("Failed to set timeout");
    
    let mut current_frame_id: Option<u32> = None;
    let mut last_completed_frame_id: Option<u32> = None;
    let mut keyframe_requested = false;
    let mut fragments: Vec<Option<Vec<u8>>> = Vec::new();
    let mut frame_metadata: Option<(u32, u32, usize, u16)> = None; // (width, height, total_size, total_frags)
    let mut received_count = 0;

    loop {
        let mut buf = [0u8; MAX_PACKET_SIZE];
        
        match socket.recv_from(&mut buf) {
            Ok((size, _)) => {
                if size < HEADER_SIZE {
                    eprintln!("Packet too small: {} bytes", size);
                    continue;
                }

                // Parse header
                let frame_id = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
                let frag_idx = u16::from_be_bytes([buf[4], buf[5]]);
                let total_frags = u16::from_be_bytes([buf[6], buf[7]]);
                let width = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
                let height = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
                let frame_size = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]);

                let data = &buf[HEADER_SIZE..size];

                // Check if this is a new frame
                if current_frame_id.is_none() || current_frame_id.unwrap() != frame_id {
                    // Check if we skipped frames
                    let mut request_keyframe = false;
                    
                    if let Some(prev_id) = current_frame_id {
                        // Previous frame was incomplete
                        println!("[RECEIVER] Frame {} incomplete, requesting keyframe", prev_id);
                        request_keyframe = true;
                    }
                    
                    if let Some(last_id) = last_completed_frame_id {
                        // Check if frames were skipped (handle wraparound)
                        let expected_next = last_id.wrapping_add(1);
                        if frame_id != expected_next {
                            let skipped = if frame_id > last_id {
                                frame_id - last_id - 1
                            } else {
                                // Wraparound case
                                (u32::MAX - last_id) + frame_id
                            };
                            println!("[RECEIVER] Detected {} skipped frame(s) (expected {}, got {})", 
                                skipped, expected_next, frame_id);
                            request_keyframe = true;
                        }
                    }
                    
                    if request_keyframe {
                        let keyframe_request = [0xFFu8];
                        control_socket.send_to(&keyframe_request, sender_addr).ok();
                    }

                    current_frame_id = Some(frame_id);
                    fragments = vec![None; total_frags as usize];
                    frame_metadata = Some((width, height, frame_size as usize, total_frags));
                    received_count = 0;
                }

                // Store fragment
                if (frag_idx as usize) < fragments.len() && fragments[frag_idx as usize].is_none() {
                    fragments[frag_idx as usize] = Some(data.to_vec());
                    received_count += 1;
                }

                // Check if frame is complete
                if let Some((w, h, total_size, total)) = frame_metadata {
                    if received_count == total {
                        // Reassemble frame
                        let mut frame_data = Vec::with_capacity(total_size);
                        for frag in &fragments {
                            if let Some(data) = frag {
                                frame_data.extend_from_slice(data);
                            }
                        }

                        println!("[RECEIVER] Received complete frame {} ({}x{}, {} bytes)",
                            frame_id, w, h, frame_data.len());

                        sender.send(Some(EncodedFrame {
                            data: frame_data,
                            dimensions: (w as usize, h as usize),
                        })).ok();

                        // Update last completed frame ID
                        last_completed_frame_id = Some(frame_id);

                        // Reset for next frame
                        current_frame_id = None;
                        fragments.clear();
                        frame_metadata = None;
                        received_count = 0;
                    }
                }
            }
            Err(e) => {
                eprintln!("Receive error: {:?}", e);
                // On timeout or error, if we have an incomplete frame, request keyframe
                if current_frame_id.is_some() {
                    println!("[RECEIVER] Timeout with incomplete frame, requesting keyframe");
                    let keyframe_request = [0xFFu8];
                    control_socket.send_to(&keyframe_request, sender_addr).ok();
                    current_frame_id = None;
                }
            }
        }
    }
}

pub fn decoding_loop(receiver: Receiver<Option<EncodedFrame>>, sender: SyncSender<FrameRgb8>){
    let mut decoder = decodedframeiterator::H264Decoder::new().expect("no se pudo crear el decoder");
    loop{
        let mut encoded_option = receiver.recv().expect("no se pudo leer del channel recv->decoder");
        match encoded_option {
            Some(encoded_frame) => {
                match decoder.decode(&encoded_frame){
                    Ok(Some(frame)) => {sender.send(frame).expect("no se pudo usar el canal");},
                    _ => continue,
                }
            }
            None => {
                eprintln!("Encoding yielded nothing");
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
enum SendingMessages{
    Ok,
    NewKeyframe,
    Fin,
}