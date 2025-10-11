use crate::media_capture_n_encoding::decodedframe::{DecodedFrame, PixelFormat};
use crate::media_capture_n_encoding::frameiterator_decode::FrameSource;
use openh264::decoder;
use openh264::formats::YUVSource;
use std::io::{BufRead, BufReader, Read};
use std::net::TcpStream;

#[derive(Debug)]
pub struct NetworkFrameSourceError {
    message: String,
}

impl NetworkFrameSourceError {
    fn new(message: String) -> Self {
        Self { message }
    }
}

impl std::fmt::Display for NetworkFrameSourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NetworkFrameSource error: {}", self.message)
    }
}

impl std::error::Error for NetworkFrameSourceError {}

impl From<std::io::Error> for NetworkFrameSourceError {
    fn from(err: std::io::Error) -> Self {
        NetworkFrameSourceError::new(format!("IO error: {}", err))
    }
}

impl From<openh264::Error> for NetworkFrameSourceError {
    fn from(err: openh264::Error) -> Self {
        NetworkFrameSourceError::new(format!("OpenH264 error: {:?}", err))
    }
}

impl From<std::num::ParseIntError> for NetworkFrameSourceError {
    fn from(err: std::num::ParseIntError) -> Self {
        NetworkFrameSourceError::new(format!("Parse error: {}", err))
    }
}

/// Network-based frame source that receives H.264 encoded frames over TCP
/// and decodes them into DecodedFrame objects
pub struct NetworkFrameSource {
    reader: BufReader<TcpStream>,
    decoder: decoder::Decoder,
    frame_count: usize,
}

impl NetworkFrameSource {
    pub fn new(stream: TcpStream) -> Result<Self, NetworkFrameSourceError> {
        let reader = BufReader::new(stream);
        let decoder = decoder::Decoder::new()?;
        
        Ok(Self {
            reader,
            decoder,
            frame_count: 0,
        })
    }
    
    pub fn connect(addr: &str) -> Result<Self, NetworkFrameSourceError> {
        println!("Connecting to sender at {}...", addr);
        let stream = TcpStream::connect(addr)?;
        Self::new(stream)
    }
    
    pub fn frame_count(&self) -> usize {
        self.frame_count
    }
}

impl FrameSource for NetworkFrameSource {
    type Error = NetworkFrameSourceError;
    
    fn next_frame(&mut self) -> Result<Option<DecodedFrame>, Self::Error> {
        // Read frame dimensions or end signal
        let mut line = String::new();
        let bytes_read = self.reader.read_line(&mut line)?;
        
        if bytes_read == 0 {
            println!("Connection closed by sender");
            return Ok(None);
        }
        
        let line = line.trim();
        if line == "END" {
            println!("Received end signal from sender");
            return Ok(None);
        }
        
        // Parse dimensions
        let dimensions: Vec<&str> = line.split('x').collect();
        if dimensions.len() != 2 {
            return Err(NetworkFrameSourceError::new(
                format!("Invalid dimension format: {}", line)
            ));
        }
        
        let width: u32 = dimensions[0].parse()?;
        let height: u32 = dimensions[1].parse()?;
        
        // Read data size
        let mut size_line = String::new();
        self.reader.read_line(&mut size_line)?;
        let data_size: usize = size_line.trim().parse()?;
        
        // Read encoded data
        let mut encoded_data = vec![0u8; data_size];
        self.reader.read_exact(&mut encoded_data)?;
        
        self.frame_count += 1;
        println!("Received frame {} ({}x{}, {} bytes)", 
                 self.frame_count, width, height, data_size);
        
        // Skip empty frames (0 bytes usually means no update)
        if data_size == 0 {
            println!("Skipping empty frame {}", self.frame_count);
            // Recursively call to get the next non-empty frame
            return self.next_frame();
        }
        
        // Decode the frame
        match self.decoder.decode(&encoded_data)? {
            Some(decoded_yuv) => {
                // Convert YUV to RGB
                let (w, h) = decoded_yuv.dimensions();
                let mut rgb_data = vec![0; decoded_yuv.rgb8_len()];
                decoded_yuv.write_rgb8(&mut rgb_data);
                
                println!("🎬 Decoded frame {} successfully", self.frame_count);
                
                Ok(Some(DecodedFrame::new(
                    rgb_data,
                    w as u32,
                    h as u32,
                    PixelFormat::RGB8,
                )))
            }
            None => {
                println!("No picture available for frame {}", self.frame_count);
                // Recursively call to get the next frame instead of stopping
                self.next_frame()
            }
        }
    }
}