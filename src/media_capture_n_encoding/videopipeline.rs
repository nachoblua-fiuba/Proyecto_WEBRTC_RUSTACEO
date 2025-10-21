use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8,FrameRgb8};
use super::{decodedframeiterator, framergb8, opencvsource};


use crate:: media_capture_n_encoding::opencvsource::OpencvSource;
use std::net::TcpStream;
use std::sync::{Arc, RwLock};
use std::thread;
use std::sync::mpsc::{self, Receiver, SyncSender};

use std::net::TcpListener;

use std::io::Write;
use std::sync::atomic::{fence, Ordering};

use super::decodedframeiterator::{DecodeFrame,H264Decoder};

use opencv::highgui;

use std::io::{BufReader,Read,BufRead};

pub fn main_thread() {
    // create shared latest available frame buffer with RwLock - start with None
    let buffer = Arc::new(RwLock::new(None::<FrameRgb8>));
    
    // create channel for encoded frames from encoding_frame to sending_thread
    let (tx, rx) = mpsc::sync_channel(0);
    // create channel for messages from sending_threads to encoding_thread
    let (ready_tx, ready_rx) = mpsc::sync_channel(0);
    
    // create capture thread
    let buffer_clone = Arc::clone(&buffer);
    let capture_handle = thread::spawn(move || {
        capture_loop(buffer_clone);
    });
    
    // create encoding thread
    let buffer_clone = Arc::clone(&buffer);
    let encoding_handle = thread::spawn(move || {
        encoding_loop(buffer_clone, tx, ready_rx);
    });
    
    // TCP Listener
    let listener = TcpListener::bind("127.0.0.1:8080")
        .expect("Failed to bind to address");
    println!("Sender listening on 127.0.0.1:8080");
    println!("Waiting for receiver to connect...");
    
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("Client connected!");
                
                let sending_handle = thread::spawn(move || {
                    sending_loop(rx,ready_tx, stream,);
                });
                
                if let Err(e) = sending_handle.join() {
                    eprintln!("Sending thread panicked: {:?}", e);
                }
                
                break;
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }
}

pub fn main_thread_receiver(stream: TcpStream){
    let (tx, rx) = mpsc::sync_channel(0);
    let (tx1, rx1) = mpsc::sync_channel(0);
    let receiving_handle = thread::spawn(move || {
        receiving_loop(stream,tx);
    });
    let decoding_handle = thread::spawn(move || {
        decoding_loop(rx,tx1);
    });
    displaying_loop(rx1);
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

// Updated encoding loop to wait for valid frames
pub fn encoding_loop(buffer: Arc<RwLock<Option<FrameRgb8>>>, sender: SyncSender<EncodedFrame>, receiver: Receiver<SendingMessages>) {
    let mut encoder = H264Encoder::new()
        .expect("No se pudo crear el encoder");
    
    loop {
        let encoded = {
            let reader = buffer.read()
                .expect("no se pudo adquirir el frame actual para leer");
            
            // Wait until we have a valid frame
            match reader.as_ref() {
                Some(frame) => encoder.encode(frame)
                    .expect("Failed to encode frame"),
                None => {
                    // Release lock and wait a bit before trying again
                    drop(reader);
                    //std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                }
            }
        };
        
        //println!("[ENCODING_THREAD] pude codificar un frame, por enviarlo"); WORKS
        //std::thread::sleep(Duration::from_micros(10)); WORKS
        //std::thread::yield_now(); WORKS
        //std::hint::black_box(()); DOESNT WORK
        //fence(Ordering::SeqCst); DOESNT WORK
        if let Err(e) = sender.send(encoded) {
            eprintln!("Failed to send encoded frame: {}", e);
            break;
        }
        match receiver.recv(){
            Ok(SendingMessages::Ok) => continue,
            Ok(SendingMessages::NewKeyframe) => continue,
            Ok(SendingMessages::Fin) => break, 
            Err(_) => {println!("No pude recivir de sending_loop")}
        }
    }
}

pub fn sending_loop(receiver: Receiver<EncodedFrame>, sender: SyncSender<SendingMessages>, mut stream : TcpStream){
    let mut i = 0;
    loop{
        let mut encoded_result = receiver.recv();
        match encoded_result {
            Ok(encoded_frame) => {
                let (width, height) = encoded_frame.dimensions();
                //println!("Frame {}: {}x{} - {} bytes", i + 1, width, height, encoded_frame.len());
                
                let frame_info = format!("{}x{}\n", width, height);
                stream.write_all(frame_info.as_bytes()).expect("error");
                
                let size_info = format!("{}\n", encoded_frame.len());
                stream.write_all(size_info.as_bytes()).expect("error");
                
                stream.write_all(encoded_frame.data()).expect("error");
                stream.flush().expect("error");
                
                //let frame_iter_time = frame_iter_start.elapsed();
                //println!("Frame {} iteration took: {:?}", i + 1, frame_iter_time);
                //println!("[SENDING_TREAD]Sent frame {} to receiver", i + 1);
            }
            Err(e) => {
                eprintln!("Encoding failed: {:?}", e);
                break;
            }
        }
        i += 1;
        sender.send(SendingMessages::Ok);
    }
}

pub fn receiving_loop(stream: TcpStream, sender: SyncSender<Option<EncodedFrame>>){
    let mut frame_count = 0;
    let mut reader = BufReader::new(stream);

    loop{
        let mut line = String::new();
        let bytes_read = reader.read_line(&mut line).expect("no pude leer una linea");
        
        if bytes_read == 0 {
            println!("Connection closed by sender");
            break;
        }
        
        let line = line.trim();
        if line == "END" {
            println!("Received end signal from sender");
            break;
        }
        
        let dimensions: Vec<&str> = line.split('x').collect();
        if dimensions.len() != 2 {
            // return Err(NetworkFrameSourceError::new(
            //     format!("Invalid dimension format: {}", line)
            // ));
            break;
        }
        
        let width: u32 = dimensions[0].parse().expect("no se pudo parsear correctamente");
        let height: u32 = dimensions[1].parse().expect("no se pudo parsear correctamente");
        
        let mut size_line = String::new();
        reader.read_line(&mut size_line).expect("no se pudo leer la linea correctamente");
        let data_size: usize = size_line.trim().parse().expect("no se pudo parsear correctamente");
        
        let mut encoded_data = vec![0u8; data_size];
        reader.read_exact(&mut encoded_data).expect("No se pudo leer correctamente");
        
        frame_count += 1;
        println!("Received frame {} ({}x{}, {} bytes)", 
                 frame_count, width, height, data_size);
        
        if data_size == 0 {
            println!("Skipping empty frame {}",frame_count);
            // get the next non-empty frame
            continue;
        }

        sender.send(Some(EncodedFrame {
            data: encoded_data,
            dimensions: (width as usize, height as usize),
        }));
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