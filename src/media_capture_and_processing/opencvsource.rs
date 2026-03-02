use opencv::{
    core::Mat,
    imgproc,
    prelude::*,
    videoio::{self, CAP_PROP_FRAME_HEIGHT, CAP_PROP_FRAME_WIDTH, VideoCapture},
};

use crate::media_capture_and_processing::framergb8::{CaptureError, FrameRgb8, GenerateFrameRgb8};

/// errores posibles al usar opencv como fuente de video
#[derive(Debug)]
pub enum OpencvError {
    /// error de la libreria OpenCV
    OpenCvError(opencv::Error),
    /// la camara no se pudo abrir
    CameraNotOpened,
    /// fallo al leer el frame
    FailedToReadFrame,
    /// fallo la conversion de formato
    ConversionFailed,
    /// la matriz no es continua en memoria
    NonContinuousMatrix,
}

impl From<opencv::Error> for OpencvError {
    fn from(err: opencv::Error) -> Self {
        OpencvError::OpenCvError(err)
    }
}

/// fuente de video usando opencv para capturar desde una camara
pub struct OpencvSource {
    camera: VideoCapture,
    bgr_frame: Mat,
    rgb_frame: Mat,
}

impl OpencvSource {
    /// crea una nueva fuente opencv con el indice de camara especificado
    pub fn new(camera_index: i32) -> Result<Self, OpencvError> {
        let camera = VideoCapture::new(camera_index, videoio::CAP_ANY)?;

        if !camera.is_opened()? {
            return Err(OpencvError::CameraNotOpened);
        }

        Ok(Self {
            camera,
            bgr_frame: Mat::default(),
            rgb_frame: Mat::default(),
        })
    }

    /// crea una nueva fuente opencv con resolucion especifica
    pub fn with_resolution(
        camera_index: i32,
        width: i32,
        height: i32,
    ) -> Result<Self, OpencvError> {
        let mut source = Self::new(camera_index)?;
        source.camera.set(CAP_PROP_FRAME_WIDTH, width as f64)?;
        source.camera.set(CAP_PROP_FRAME_HEIGHT, height as f64)?;
        Ok(source)
    }

    /// retorna la resolucion actual de la camara
    pub fn get_resolution(&self) -> Result<(usize, usize), OpencvError> {
        let width = self.camera.get(CAP_PROP_FRAME_WIDTH)? as usize;
        let height = self.camera.get(CAP_PROP_FRAME_HEIGHT)? as usize;
        Ok((width, height))
    }
}

impl GenerateFrameRgb8 for OpencvSource {
    type Error = OpencvError;

    fn next_frame(&mut self) -> Result<FrameRgb8, Self::Error> {
        if !self.camera.read(&mut self.bgr_frame)? {
            return Err(OpencvError::FailedToReadFrame);
        }

        if self.bgr_frame.empty() {
            return Err(OpencvError::FailedToReadFrame);
        }

        // BGR=>RGB
        imgproc::cvt_color_def(&self.bgr_frame, &mut self.rgb_frame, imgproc::COLOR_BGR2RGB)?;

        if !self.rgb_frame.is_continuous() {
            return Err(OpencvError::NonContinuousMatrix);
        }

        let width = self.rgb_frame.cols() as usize;
        let height = self.rgb_frame.rows() as usize;

        let data = self.rgb_frame.data_bytes()?.to_vec();

        FrameRgb8::new(data, width, height).map_err(|_| OpencvError::ConversionFailed)
    }
}

impl From<OpencvError> for CaptureError<OpencvError> {
    fn from(err: OpencvError) -> Self {
        CaptureError::GenerationError(err)
    }
}
