use std::fmt;

use crate::media_capture_n_encoding::{frameiterator::FrameIterator, framergb8::{FrameRgb8, GenerateFrameRgb8}};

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

#[derive(Debug)]
pub enum EncodingError<E>{
    CantCreateEncoder(E),
    EncodingError(E),
    FormatConversionError(E),
}

use openh264::{encoder, formats, Error};

pub struct H264Encoder {
    encoder: encoder::Encoder,
}

impl H264Encoder {
    pub fn new() -> Result<Self, EncodingError<openh264::Error>> {
        let encoder = encoder::Encoder::new().map_err(|e| EncodingError::CantCreateEncoder(e))?;
        Ok(Self { encoder })
    }

    pub fn force_intra_frame(&mut self){
        println!("The encoder is going to produce a new keyframe");
        self.encoder.force_intra_frame();
        println!("The encoder was forced to produce a new keyframe");
    }
}

impl EncodeFrame for H264Encoder {
    type Error = EncodingError<openh264::Error>;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error> {
        let (width, height) = frame.dimensions();
        
        // RGB => YUV
        let rgb_source = formats::RgbSliceU8::new(frame.data(), (width, height));
        let yuv_source = formats::YUVBuffer::from_rgb8_source(rgb_source);
        
        let encoded = self.encoder.encode(&yuv_source)
            .map_err(|e| EncodingError::EncodingError(e))?;
        
        let encoded_data = encoded.to_vec();
        
        Ok(EncodedFrame {
            data: encoded_data,
            dimensions: (width, height),
        })
    }
}