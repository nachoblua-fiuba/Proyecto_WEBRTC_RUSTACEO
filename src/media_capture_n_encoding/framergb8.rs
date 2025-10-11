pub trait GenerateFrameRgb8 {
    type Error;
    
    fn next_frame(&mut self) -> Result<FrameRgb8, Self::Error>;
}

// Frame-specific errors
#[derive(Debug)]
pub enum FrameError {
    IncompatibleSizes { expected: usize, got: usize },
}

// Wrapper that combines frame errors with generation errors
#[derive(Debug)]
pub enum CaptureError<E> {
    FrameError(FrameError),
    GenerationError(E),
}

impl<E> From<FrameError> for CaptureError<E> {
    fn from(err: FrameError) -> Self {
        CaptureError::FrameError(err)
    }
}

pub struct FrameRgb8 { //fijarse mas adelante el tema de los sealed trait pattern para hacer que solamente sea generic sobre un conjunto de tipos....
    data: Vec<u8>,
    width: usize,
    height: usize,
}

impl FrameRgb8 { 
    pub fn new(data: Vec<u8>, width: usize, height: usize) -> Result<Self, FrameError> {
        let expected = width * height * 3;
        if data.len() == expected {
            Ok(Self { data, width, height })
        } else {
            Err(FrameError::IncompatibleSizes {
                expected,
                got: data.len(),
            })
        }
    }
    
    pub fn data(&self) -> &[u8] {
        &self.data
    }
    
    pub fn dimensions(&self) -> (usize, usize) {
        (self.width, self.height)
    }
    
    pub fn into_data(self) -> Vec<u8> {
        self.data
    }
}

