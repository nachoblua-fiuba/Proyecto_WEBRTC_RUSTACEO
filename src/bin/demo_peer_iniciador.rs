use std::net::TcpStream;

use roomrtc::media_capture_n_encoding::videopipeline;

fn main() -> Result<(), Box<dyn std::error::Error>> {   
    let stream = TcpStream::connect("192.168.10.91:8080")?;
    let stream_copy = stream.try_clone()?;
    let main_handle = std::thread::spawn(move || {
        videopipeline::main_thread(stream_copy);
    });
    videopipeline::main_thread_receiver(stream);
    main_handle.join().unwrap();
    Ok(())
}