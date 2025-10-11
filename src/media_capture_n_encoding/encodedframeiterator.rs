use std::fmt;

use crate::media_capture_n_encoding::{frameiterator::FrameIterator, framergb8::{FrameRgb8, GenerateFrameRgb8}};

#[derive(Debug)]
pub enum EncodingError<T> {
    FrameError(T),
    EncoderError(String),
    FormatConversionError(String),
}

impl<T: fmt::Debug> fmt::Display for EncodingError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EncodingError::FrameError(e) => write!(f, "Frame capture error: {:?}", e),
            EncodingError::EncoderError(e) => write!(f, "H.264 encoder error: {}", e),
            EncodingError::FormatConversionError(e) => write!(f, "Format conversion error: {}", e),
        }
    }
}

impl<T: fmt::Debug> std::error::Error for EncodingError<T> {}

pub struct EncodedFrame {
    pub data: Vec<u8>,
    pub dimensions: (usize, usize),
    //pub sequence: usize,
}

impl EncodedFrame {
    pub fn len(&self) -> usize {
        self.data.len()
    }
    pub fn data(&self) -> &[u8] {
        &self.data
    }
    pub fn into_data(self) -> Vec<u8> {
        self.data
    }
    pub fn dimensions(&self) -> (usize, usize) {
        self.dimensions
    }
}

pub trait EncodeFrame{
    type Error;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error>;
}

pub struct EncodedFrameIterator<S: GenerateFrameRgb8, E: EncodeFrame> {
    frame_iterator: FrameIterator<S>,
    encoder: E,
}
impl<S: GenerateFrameRgb8, E: EncodeFrame> EncodedFrameIterator<S,E> {
    pub fn new(source: S, encoder: E) -> Self {
        Self { frame_iterator: FrameIterator::new(source), encoder }
    }
}

impl<S: GenerateFrameRgb8, E: EncodeFrame> Iterator for EncodedFrameIterator<S,E> {
    type Item = Result<EncodedFrame, EncodingError<S::Error>>;

    fn next(&mut self) -> Option<Self::Item> {
        let iterator_start = std::time::Instant::now();
        println!("EncodedFrameIterator next() starting...");
        
        // Get the next frame from the frame iterator
        let result = match self.frame_iterator.next()? {
            Ok(frame) => {
                // Encode the frame using the encoder
                match self.encoder.encode(&frame) {
                    Ok(encoded_frame) => Some(Ok(encoded_frame)),
                    Err(_e) => Some(Err(EncodingError::EncoderError("Encoding failed".to_string()))),
                }
            }
            Err(frame_error) => Some(Err(EncodingError::FrameError(frame_error))),
        };
        
        let iterator_time = iterator_start.elapsed();
        println!("EncodedFrameIterator next() took: {:?}", iterator_time);
        
        result
    }
}

// Concrete H.264 encoder implementation
use openh264::{encoder, formats};

pub struct H264Encoder {
    encoder: encoder::Encoder,
}

impl H264Encoder {
    pub fn new() -> Result<Self, String> {
        let encoder = encoder::Encoder::new()
            .map_err(|e| format!("Failed to create H.264 encoder: {:?}", e))?;
        Ok(Self { encoder })
    }
}

impl EncodeFrame for H264Encoder {
    type Error = String;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error> {
        let (width, height) = frame.dimensions();
        
        // Convert RGB to YUV
        let rgb_source = formats::RgbSliceU8::new(frame.data(), (width, height));
        let yuv_source = formats::YUVBuffer::from_rgb8_source(rgb_source);
        
        // Encode with H.264
        let encoded = self.encoder.encode(&yuv_source)
            .map_err(|e| format!("H.264 encoding failed: {:?}", e))?;
        
        let encoded_data = encoded.to_vec();
        
        Ok(EncodedFrame {
            data: encoded_data,
            dimensions: (width, height),
        })
    }
}