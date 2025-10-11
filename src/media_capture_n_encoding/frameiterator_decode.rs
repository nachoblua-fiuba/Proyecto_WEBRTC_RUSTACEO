use crate::media_capture_n_encoding::decodedframe::DecodedFrame;
use std::error::Error;

/// Core trait for sources that can provide decoded frames
pub trait FrameSource {
    type Error: Error + Send + Sync + 'static;
    
    /// Get the next decoded frame from this source
    /// Returns:
    /// - Ok(Some(frame)) - Successfully decoded a frame
    /// - Ok(None) - End of stream reached
    /// - Err(error) - An error occurred
    fn next_frame(&mut self) -> Result<Option<DecodedFrame>, Self::Error>;
}

/// Iterator wrapper that turns any FrameSource into a standard Iterator
pub struct DecodedFrameIterator<S: FrameSource> {
    source: S,
}

impl<S: FrameSource> DecodedFrameIterator<S> {
    pub fn new(source: S) -> Self {
        Self { source }
    }
}

impl<S: FrameSource> Iterator for DecodedFrameIterator<S> {
    type Item = Result<DecodedFrame, S::Error>;
    
    fn next(&mut self) -> Option<Self::Item> {
        match self.source.next_frame() {
            Ok(Some(frame)) => Some(Ok(frame)),
            Ok(None) => None, // End of stream
            Err(e) => Some(Err(e)),
        }
    }
}

// Convenience method to create iterator from any FrameSource
pub trait IntoFrameIterator: FrameSource + Sized {
    fn into_frame_iter(self) -> DecodedFrameIterator<Self> {
        DecodedFrameIterator::new(self)
    }
}

// Blanket implementation for all FrameSources
impl<T: FrameSource> IntoFrameIterator for T {}