// use std::fmt;

// use crate::media_capture_n_encoding::{encodedframergb8::{EncodeFrame,EncodingError},frameiterator::FrameIterator, framergb8::{FrameRgb8, GenerateFrameRgb8}};

// pub struct EncodedFrameIterator<S: GenerateFrameRgb8, E: EncodeFrame> {
//     frame_iterator: FrameIterator<S>,
//     encoder: E,
// }
// impl<S: GenerateFrameRgb8, E: EncodeFrame> EncodedFrameIterator<S,E> {
//     pub fn new(source: S, encoder: E) -> Self {
//         Self { frame_iterator: FrameIterator::new(source), encoder }
//     }
// }

// impl<S: GenerateFrameRgb8, E: EncodeFrame> Iterator for EncodedFrameIterator<S,E> {
//     type Item = Result<EncodedFrame, EncodingError<S::Error>>;

//     fn next(&mut self) -> Option<Self::Item> {
//         let iterator_start = std::time::Instant::now();
//         println!("EncodedFrameIterator next() starting...");
        
//         let result = match self.frame_iterator.next()? {
//             Ok(frame) => {
//                 match self.encoder.encode(&frame) {
//                     Ok(encoded_frame) => Some(Ok(encoded_frame)),
//                     Err(_e) => Some(Err(EncodingError::EncoderError("Encoding failed".to_string()))),
//                 }
//             }
//             Err(frame_error) => Some(Err(EncodingError::FrameError(frame_error))),
//         };
        
//         let iterator_time = iterator_start.elapsed();
//         println!("EncodedFrameIterator next() took: {:?}", iterator_time);
        
//         result
//     }
// }
