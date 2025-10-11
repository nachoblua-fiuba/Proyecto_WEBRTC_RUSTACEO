use crate::media_capture_n_encoding::framergb8::{GenerateFrameRgb8,FrameRgb8};
pub struct FrameIterator<T: GenerateFrameRgb8> {
    source: T,
}

impl<T: GenerateFrameRgb8> FrameIterator<T> {
    pub fn new(source: T) -> Self {
        Self { source }
    }
}

impl<T: GenerateFrameRgb8> Iterator for FrameIterator<T> {
    type Item = Result<FrameRgb8, T::Error>;
    
    fn next(&mut self) -> Option<Self::Item> {
        // Always returns Some - camera streams don't really "end"
        // Users can use .take(n) or break to stop
        Some(self.source.next_frame())
    }
}