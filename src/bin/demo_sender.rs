use std::io::Write;
use std::net::{TcpListener, TcpStream};

use roomrtc::{
    media_capture_n_encoding::opencvsource::OpencvSource,
    media_capture_n_encoding::encodedframeiterator::{EncodedFrameIterator, H264Encoder}
};

fn handle_client(
    mut stream: TcpStream,
    camera_index: i32,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("Client connected: {}", stream.peer_addr()?);
    
    // Create the OpenCV source and encoder
    let source = OpencvSource::new(camera_index).expect("no se pudo crear la fuente");
    let encoder = H264Encoder::new()?;
    
    // Create the encoded frame iterator
    let encoded_frames = EncodedFrameIterator::new(source, encoder);
    
    // Start timer for entire 100-frame loop
    let total_loop_start = std::time::Instant::now();
    println!("Starting to send 100 frames...");
    
    for (i, encoded_result) in encoded_frames.take(1000).enumerate() {
        let frame_iter_start = std::time::Instant::now();
        
        match encoded_result {
            Ok(encoded_frame) => {
                let (width, height) = encoded_frame.dimensions();
                println!("Frame {}: {}x{} - {} bytes", i + 1, width, height, encoded_frame.len());
                
                // Send frame dimensions
                let frame_info = format!("{}x{}\n", width, height);
                stream.write_all(frame_info.as_bytes())?;
                
                // Send encoded data size
                let size_info = format!("{}\n", encoded_frame.len());
                stream.write_all(size_info.as_bytes())?;
                
                // Send encoded data
                stream.write_all(encoded_frame.data())?;
                stream.flush()?;
                
                let frame_iter_time = frame_iter_start.elapsed();
                println!("Frame {} iteration took: {:?}", i + 1, frame_iter_time);
                println!("Sent frame {} to receiver", i + 1);
            }
            Err(e) => {
                eprintln!("Encoding failed: {:?}", e);
                break;
            }
        }
    }
    
    // Calculate and print total loop time
    let total_loop_time = total_loop_start.elapsed();
    println!("TOTAL TIME FOR 100 FRAMES: {:?}", total_loop_time);
    println!("Average time per frame: {:?}", total_loop_time / 100);
    println!("Effective frame rate: {:.2} FPS", 100.0 / total_loop_time.as_secs_f64());
    
    // Send end signal
    stream.write_all(b"END\n")?;
    stream.flush()?;
    
    println!("All frames sent!");
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting H.264 sender with OpenCV...");
    
    // Camera index (0 for default camera)
    let camera_index = 0;
    
    // Set up TCP server
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    println!("Sender listening on 127.0.0.1:8080");
    println!("Waiting for receiver to connect...");
    
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                if let Err(e) = handle_client(stream, camera_index) {
                    eprintln!("Error handling client: {}", e);
                }
                break; // Handle one client then exit
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }
    
    Ok(())
}