use crate::logging::logger::Logger;
use crate::media_capture_and_processing::framergb8::FrameRgb8;

/// frame de video codificado con sus dimensiones
pub struct EncodedFrame {
    pub data: Vec<u8>,
    pub dimensions: (usize, usize),
}

impl EncodedFrame {
    /// retorna la longitud de los datos codificados
    pub fn len(&self) -> usize {
        self.data.len()
    }
    /// retorna una referencia a los datos codificados
    pub fn data(&self) -> &[u8] {
        &self.data
    }
    /// consume el frame y retorna los datos
    pub fn into_data(self) -> Vec<u8> {
        self.data
    }
    /// retorna las dimensiones (ancho, alto) del frame
    pub fn dimensions(&self) -> (usize, usize) {
        self.dimensions
    }

    /// verifica si el frame esta vacio
    pub fn is_empty(&self) -> bool {
        self.data.len() == 0
    }
}

/// trait para codificar frames de video
pub trait EncodeFrame {
    type Error;

    fn encode(&mut self, frame: &FrameRgb8) -> Result<EncodedFrame, Self::Error>;
    fn force_intra_frame(&mut self);
}

/// errores posibles durante la codificacion
#[derive(Debug)]
pub enum EncodingError<E> {
    CantCreateEncoder(E),
    EncodingError(E),
    FormatConversionError(E),
}

use openh264::{encoder, formats};

/// codificador de video h264
pub struct H264Encoder {
    encoder: encoder::Encoder,
}

impl H264Encoder {
    /// crea un nuevo codificador h264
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
