use roomrtc::media_capture_n_encoding::{
    networkframesource::NetworkFrameSource,
    decodedframeiterator::IntoFrameIterator,
};
use opencv::highgui;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Starting H.264 receiver with OpenCV display...");
    
    let window_name = "H.264 Video Stream";
    highgui::named_window(window_name, highgui::WINDOW_AUTOSIZE)?;
    
    let source = NetworkFrameSource::connect("127.0.0.1:8080")?;
    let decoded_frames = source.into_frame_iter();
    
    let mut displayed_count = 0;
    
    for (i, frame_result) in decoded_frames.enumerate() {
        match frame_result {
            Ok(frame) => {
                displayed_count += 1;
                
                frame.display_opencv(window_name)?;
                
                println!("Displayed frame {} ({}x{}, {} bytes)", 
                         displayed_count, frame.width(), frame.height(), frame.len());
                
                let key = highgui::wait_key(1)?;
                if key == 27 { // ESC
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
    
    highgui::destroy_all_windows()?;
    Ok(())
}