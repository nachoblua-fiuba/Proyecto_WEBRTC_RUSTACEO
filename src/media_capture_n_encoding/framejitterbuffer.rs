use std::collections::VecDeque;
use std::time::{Duration, Instant};
use crate::media_capture_n_encoding::encodedframergb8::EncodedFrame;

/// A simple frame jitter buffer for encoded video frames
pub struct FrameJitterBuffer {
    buffer: VecDeque<EncodedFrame>,
    min_frames: usize,
    buffering: bool,
    buffering_start: Option<Instant>,
    initial_delay: Duration,
    
    // Stats
    total_pushes: u64,
    total_pops: u64,
    total_drops: u64,
}

impl FrameJitterBuffer {
    const MAX_BUFFER_CAPACITY: usize = 10;

    pub fn new(initial_delay: Duration, _frame_interval: Duration) -> Self {
        println!("[JITTER-BUFFER] Init: initial_delay={:?}", initial_delay);
        Self {
            buffer: VecDeque::with_capacity(Self::MAX_BUFFER_CAPACITY),
            min_frames: 2,
            buffering: true,
            buffering_start: None,
            initial_delay,
            total_pushes: 0,
            total_pops: 0,
            total_drops: 0,
        }
    }

    /// Push a frame into the buffer
    pub fn push(&mut self, _timestamp: u32, frame: EncodedFrame) {
        self.total_pushes += 1;

        // Start buffering timer on first frame
        if self.buffering_start.is_none() {
            self.buffering_start = Some(Instant::now());
            println!("[JITTER-BUFFER] Buffering started, waiting {:?}", self.initial_delay);
        }

        // Drop oldest if buffer is full
        if self.buffer.len() >= Self::MAX_BUFFER_CAPACITY {
            self.buffer.pop_front();
            self.total_drops += 1;
            println!("⚠️ [JITTER-BUFFER] Overflow, dropped oldest (drop #{})", self.total_drops);
        }

        self.buffer.push_back(frame);
    }

    /// Pop the next frame if ready
    pub fn pop(&mut self) -> Option<EncodedFrame> {
        // Still in buffering phase?
        if self.buffering {
            if let Some(start) = self.buffering_start {
                let elapsed = start.elapsed();
                let have_enough = self.buffer.len() >= self.min_frames;
                let delay_passed = elapsed >= self.initial_delay;
                
                if have_enough && delay_passed {
                    self.buffering = false;
                    println!("[JITTER-BUFFER] Buffering complete: {} frames, {:?} elapsed", 
                             self.buffer.len(), elapsed);
                } else {
                    return None;
                }
            } else {
                return None;
            }
        }

        // Pop next frame
        if let Some(frame) = self.buffer.pop_front() {
            self.total_pops += 1;
            
            // Check for underrun
            if self.buffer.is_empty() {
                println!("[JITTER-BUFFER] ⚠️ Underrun, re-buffering");
                self.buffering = true;
                self.buffering_start = None;
            }
            
            return Some(frame);
        }

        None
    }

    /// buffer stats: (pushes, pops, drops, current_size)
    pub fn get_stats(&self) -> (u64, u64, u64, usize) {
        (self.total_pushes, self.total_pops, self.total_drops, self.buffer.len())
    }

    /// current number of frames in buffer
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }
}