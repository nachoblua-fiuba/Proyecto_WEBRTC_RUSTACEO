use roomrtc::media_capture_n_encoding::{
    networkframesource::NetworkFrameSource,
    frameiterator_decode::IntoFrameIterator,
};
use opencv::highgui;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting H.264 receiver with OpenCV display...");
    
    // Create the OpenCV window
    let window_name = "H.264 Video Stream";
    highgui::named_window(window_name, highgui::WINDOW_AUTOSIZE)?;
    
    // Create network frame source and iterator
    let source = NetworkFrameSource::connect("127.0.0.1:8080")?;
    let decoded_frames = source.into_frame_iter();
    
    let mut displayed_count = 0;
    
    // Process frames using the beautiful iterator pattern!
    for (i, frame_result) in decoded_frames.enumerate() {
        match frame_result {
            Ok(frame) => {
                displayed_count += 1;
                
                // Display frame in OpenCV window
                frame.display_opencv(window_name)?;
                
                println!("� Displayed frame {} ({}x{}, {} bytes)", 
                         displayed_count, frame.width(), frame.height(), frame.len());
                
                // Wait for a key press (1ms timeout to keep it responsive)
                let key = highgui::wait_key(1)?;
                if key == 27 { // ESC key
                    println!("ESC pressed - stopping receiver");
                    break;
                }
            }
            Err(e) => {
                eprintln!("Frame {} error: {:?}", i + 1, e);
                break;
            }
        }
    }
    
    println!("Displayed {} frames!", displayed_count);
    
    // Clean up
    highgui::destroy_all_windows()?;
    Ok(())
}