use std::fmt;

use openh264::{decoder, formats::YUVSource};

use crate::media_capture_n_encoding::{
    encodedframergb8::EncodedFrame,
    framergb8::FrameRgb8,
    networkframesource::GenerateEncodedFrame,
};

pub trait DecodeFrame {
    type Error;
    fn decode(&mut self, frame: &EncodedFrame) -> Result<Option<FrameRgb8>, Self::Error>;
}

#[derive(Debug)]
pub enum DecodingError<T> {
    SourceError(T),
    DecoderError(String),
}

impl<T: fmt::Debug> fmt::Display for DecodingError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodingError::SourceError(e) => write!(f, "Frame source error: {:?}", e),
            DecodingError::DecoderError(e) => write!(f, "Decoder error: {}", e),
        }
    }
}

impl<T: fmt::Debug> std::error::Error for DecodingError<T> {}

pub struct H264Decoder {
    decoder: decoder::Decoder,
}

impl H264Decoder {
    pub fn new() -> Result<Self, String> {
        let decoder = decoder::Decoder::new()
            .map_err(|e| format!("Failed to create H.264 decoder: {:?}", e))?;
        Ok(Self { decoder })
    }

    pub fn reset_decoder(&mut self){
        let new_decoder = decoder::Decoder::new().expect("No se pudo crear un nuewo decoder");
        self.decoder = new_decoder;
    }
}

impl DecodeFrame for H264Decoder {
    type Error = String;

    fn decode(&mut self, frame: &EncodedFrame) -> Result<Option<FrameRgb8>, Self::Error> {
        if frame.len() == 0 {
            return Ok(None);
        }

        match self
            .decoder
            .decode(frame.data())
            .map_err(|e| format!("H.264 decoding failed: {:?}", e))?
        {
            Some(decoded_yuv) => {
                let (w, h) = decoded_yuv.dimensions();
                let mut rgb_data = vec![0; decoded_yuv.rgb8_len()];
                decoded_yuv.write_rgb8(&mut rgb_data);

                let frame = FrameRgb8::new(rgb_data, w, h)
                    .map_err(|e| format!("Invalid RGB8 frame after decode: {:?}", e))?;
                Ok(Some(frame))
            }
            None => Ok(None),
        }
    }
}

pub struct DecodedFrameIterator<S: GenerateEncodedFrame, D: DecodeFrame> {
    source: S,
    decoder: D,
}

impl<S: GenerateEncodedFrame, D: DecodeFrame> DecodedFrameIterator<S, D> {
    pub fn new(source: S, decoder: D) -> Self {
        Self { source, decoder }
    }
}

impl<S, D> Iterator for DecodedFrameIterator<S, D>
where
    S: GenerateEncodedFrame,
    D: DecodeFrame,
    <D as DecodeFrame>::Error: ToString,
{
    type Item = Result<FrameRgb8, DecodingError<S::Error>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let encoded_opt = match self.source.next_frame() {
                Ok(opt) => opt,
                Err(e) => return Some(Err(DecodingError::SourceError(e))),
            }?; // None => EOS

            match self.decoder.decode(&encoded_opt) {
                Ok(Some(frame)) => return Some(Ok(frame)),
                Ok(None) => continue, // try next packet
                Err(e) => return Some(Err(DecodingError::DecoderError(e.to_string()))),
            }
        }
    }
}

pub trait IntoFrameIterator {
    type Source: GenerateEncodedFrame + Sized;
    fn into_frame_iter(self) -> DecodedFrameIterator<Self::Source, H264Decoder>;
}

impl<S> IntoFrameIterator for S
where
    S: GenerateEncodedFrame + Sized,
{
    type Source = S;
    fn into_frame_iter(self) -> DecodedFrameIterator<Self::Source, H264Decoder> {
        let decoder = H264Decoder::new().expect("Failed to create H.264 decoder");
        DecodedFrameIterator::new(self, decoder)
    }
}