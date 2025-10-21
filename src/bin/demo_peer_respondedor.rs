use std::net::{TcpListener, TcpStream};

use roomrtc::media_capture_n_encoding::{ videopipeline
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("192.168.10.91:8080")
        .expect("Failed to bind to address");
    println!("Sender listening on 192.168.10.91:8080");
    println!("Waiting for receiver to connect...");

    
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("Receiver connected!");
                let stream_copy = stream.try_clone()?;
                let main_handle = std::thread::spawn(move || {
                    videopipeline::main_thread(stream_copy);
                });
                videopipeline::main_thread_receiver(stream);
                main_handle.join().unwrap();
                break;
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }
    Ok(())
}