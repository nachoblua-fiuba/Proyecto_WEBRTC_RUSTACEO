use crate::logging::logger::Logger;
use crate::media_capture_and_processing::framergb8::FrameRgb8;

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

    pub fn is_empty(&self) -> bool {
        self.data.len() == 0
    }
}

pub trait EncodeFrame {
    type Error;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error>;
    fn force_intra_frame(&mut self);
}

#[derive(Debug)]
pub enum EncodingError<E> {
    CantCreateEncoder(E),
    EncodingError(E),
    FormatConversionError(E),
}

use openh264::{encoder, formats};

pub struct H264Encoder {
    encoder: encoder::Encoder,
}

impl H264Encoder {
    pub fn new() -> Result<Self, EncodingError<openh264::Error>> {
        let encoder = encoder::Encoder::new().map_err(EncodingError::CantCreateEncoder)?;
        Ok(Self { encoder })
    }
}

impl EncodeFrame for H264Encoder {
    type Error = EncodingError<openh264::Error>;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error> {
        let (width, height) = frame.dimensions();

        // RGB => YUV
        let rgb_source = formats::RgbSliceU8::new(frame.data(), (width, height));
        let yuv_source = formats::YUVBuffer::from_rgb8_source(rgb_source);

        let encoded = self
            .encoder
            .encode(&yuv_source)
            .map_err(EncodingError::EncodingError)?;

        let encoded_data = encoded.to_vec();

        Ok(EncodedFrame {
            data: encoded_data,
            dimensions: (width, height),
        })
    }

    fn force_intra_frame(&mut self) {
        self.encoder.force_intra_frame();
        let logger = Logger::new("H264Encoder", "media_call.log");
        logger.info("el encoder fue forzado a producir un nuevo keyframe");
    }
}
