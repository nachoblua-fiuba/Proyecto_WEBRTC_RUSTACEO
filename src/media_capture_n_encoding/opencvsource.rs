use opencv::{
    prelude::*,
    videoio::{self, VideoCapture, CAP_PROP_FRAME_WIDTH, CAP_PROP_FRAME_HEIGHT},
    core::Mat,
    imgproc,
};

use crate::media_capture_n_encoding::{framergb8::{FrameRgb8, GenerateFrameRgb8, CaptureError}};

#[derive(Debug)]
pub enum OpencvError {
    OpenCvError(opencv::Error),
    CameraNotOpened,
    FailedToReadFrame,
    ConversionFailed,
    NonContinuousMatrix, 
}

impl From<opencv::Error> for OpencvError {
    fn from(err: opencv::Error) -> Self {
        OpencvError::OpenCvError(err)
    }
}

pub struct OpencvSource {
    camera: VideoCapture,
    bgr_frame: Mat,
    rgb_frame: Mat,
}

impl OpencvSource {
    pub fn new(camera_index: i32) -> Result<Self, OpencvError> {
        let mut camera = VideoCapture::new(camera_index, videoio::CAP_ANY)?;
        
        if !camera.is_opened()? {
            return Err(OpencvError::CameraNotOpened);
        }
        
        Ok(Self {
            camera,
            bgr_frame: Mat::default(),
            rgb_frame: Mat::default(),
        })
    }
    
    pub fn with_resolution(camera_index: i32, width: i32, height: i32) -> Result<Self, OpencvError> {
        let mut source = Self::new(camera_index)?;
        source.camera.set(CAP_PROP_FRAME_WIDTH, width as f64)?;
        source.camera.set(CAP_PROP_FRAME_HEIGHT, height as f64)?;
        Ok(source)
    }
    
    pub fn get_resolution(&self) -> Result<(usize, usize), OpencvError> {
        let width = self.camera.get(CAP_PROP_FRAME_WIDTH)? as usize;
        let height = self.camera.get(CAP_PROP_FRAME_HEIGHT)? as usize;
        Ok((width, height))
    }
}

impl GenerateFrameRgb8 for OpencvSource {
    type Error = OpencvError;
    
    fn next_frame(&mut self) -> Result<FrameRgb8, Self::Error> {
        let frame_start = std::time::Instant::now();
        println!("OpenCV next_frame starting...");
        
        // Read frame from camera (BGR format)
        if !self.camera.read(&mut self.bgr_frame)? {
            return Err(OpencvError::FailedToReadFrame);
        }
        
        if self.bgr_frame.empty() {
            return Err(OpencvError::FailedToReadFrame);
        }
        
        // Convert BGR to RGB
        imgproc::cvt_color(&self.bgr_frame, &mut self.rgb_frame, imgproc::COLOR_BGR2RGB, 0)?;
        
        // Camera frames should always be continuous
        if !self.rgb_frame.is_continuous() {
            return Err(OpencvError::NonContinuousMatrix);
        }
        
        // Get dimensions
        let width = self.rgb_frame.cols() as usize;
        let height = self.rgb_frame.rows() as usize;
        
        // Extract data as Vec<u8>
        let data = self.rgb_frame.data_bytes()?.to_vec();
        
        // Create FrameRgb8 (this will validate the size)
        let result = FrameRgb8::new(data, width, height)
            .map_err(|_| OpencvError::ConversionFailed);
        
        let frame_time = frame_start.elapsed();
        println!("OpenCV next_frame took: {:?}", frame_time);
        
        result
    }
}

// Helper implementation for CaptureError
impl From<OpencvError> for CaptureError<OpencvError> {
    fn from(err: OpencvError) -> Self {
        CaptureError::GenerationError(err)
    }
}