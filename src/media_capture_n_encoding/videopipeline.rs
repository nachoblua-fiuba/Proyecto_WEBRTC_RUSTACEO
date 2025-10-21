use super::encodedframergb8::{EncodeFrame, EncodedFrame, H264Encoder};
use super::framergb8::{GenerateFrameRgb8,FrameRgb8};
use super::{framergb8, opencvsource};


use crate:: media_capture_n_encoding::opencvsource::OpencvSource;
use std::net::TcpStream;
use std::sync::{Arc, RwLock};
use std::thread;
use std::sync::mpsc::{self, Receiver, SyncSender};

use std::net::TcpListener;

use std::io::Write;
use std::sync::atomic::{fence, Ordering};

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

// pub fn receiving_loop(){

// }

// pub fn decoding_loop(){

// }

// pub fn displaying_loop(){

// }
enum SendingMessages{
    Ok,
    NewKeyframe,
    Fin,
}