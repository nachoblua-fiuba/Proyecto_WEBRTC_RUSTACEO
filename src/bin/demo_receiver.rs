use std::net::TcpStream;

use roomrtc::media_capture_n_encoding::{
    decodedframeiterator::IntoFrameIterator, networkframesource::NetworkFrameSource, videopipeline
};
use opencv::highgui;

fn main() -> Result<(), Box<dyn std::error::Error>> {   
    let stream = TcpStream::connect("127.0.0.1:8080")?;
    videopipeline::main_thread_receiver(stream);
    Ok(())
}