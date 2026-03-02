use crate::media_capture_and_processing::mediaerror::MediaError;
use openh264::{decoder, formats::YUVSource};

use crate::media_capture_and_processing::{frame_encoding::EncodedFrame, framergb8::FrameRgb8};

/// trait para decodificar frames de video
pub trait DecodeFrame {
    type Error;
    fn decode(&mut self, frame: &EncodedFrame) -> Result<Option<FrameRgb8>, Self::Error>;
    fn reset_decoder(&mut self) -> Result<(), Self::Error>;
}

/// decodificador de video h264
pub struct H264Decoder {
    decoder: decoder::Decoder,
}

impl H264Decoder {
    /// crea un nuevo decodificador h264
    pub fn new() -> Result<Self, MediaError> {
        let decoder = decoder::Decoder::new().map_err(|e| {
            MediaError::DecodingError(format!("fallo al crear decoder H.264: {:?}", e))
        })?;
        Ok(Self { decoder })
    }

    /// reinicia el decodificador creando una nueva instancia
    pub fn reset_decoder(&mut self) -> Result<(), MediaError> {
        let new_decoder = decoder::Decoder::new().map_err(|e| {
            MediaError::DecodingError(format!("fallo al crear nuevo decoder H.264: {:?}", e))
        })?;
        self.decoder = new_decoder;
        Ok(())
    }
}

impl DecodeFrame for H264Decoder {
    type Error = MediaError;

    fn decode(&mut self, frame: &EncodedFrame) -> Result<Option<FrameRgb8>, Self::Error> {
        if frame.is_empty() {
            return Ok(None);
        }

        match self.decoder.decode(frame.data()).map_err(|e| {
            MediaError::DecodingError(format!("fallo decodificacion H.264: {:?}", e))
        })? {
            Some(decoded_yuv) => {
                let (w, h) = decoded_yuv.dimensions();
                let mut rgb_data = vec![0; decoded_yuv.rgb8_len()];
                decoded_yuv.write_rgb8(&mut rgb_data);

                let frame = FrameRgb8::new(rgb_data, w, h).map_err(|e| {
                    MediaError::DecodingError(format!(
                        "frame RGB8 invalido despues de decodificar: {:?}",
                        e
                    ))
                })?;
                Ok(Some(frame))
            }
            None => Ok(None),
        }
    }

    fn reset_decoder(&mut self) -> Result<(), MediaError> {
        let new_decoder = decoder::Decoder::new().map_err(|e| {
            MediaError::DecodingError(format!("fallo al crear nuevo decoder H.264: {:?}", e))
        })?;
        self.decoder = new_decoder;
        Ok(())
    }
}
