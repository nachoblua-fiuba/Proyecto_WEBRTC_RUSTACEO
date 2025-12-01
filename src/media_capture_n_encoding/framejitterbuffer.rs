use crate::config::utils::load_usize_or_default;
use crate::logger::logger::Logger;
use crate::media_capture_n_encoding::framergb8::FrameRgb8;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

pub struct FrameJitterBuffer {
    buffer: VecDeque<FrameRgb8>,
    min_frames: usize,
    max_capacity: usize,
    buffering: bool,
    buffering_start: Option<Instant>,
    initial_delay: Duration,

    // stats
    total_pushes: u64,
    total_pops: u64,
    total_drops: u64,
}

impl FrameJitterBuffer {
    pub fn new(initial_delay: Duration) -> Self {
        let max_capacity = load_usize_or_default("media", "jitter_buffer_capacity", 10);
        let min_frames = load_usize_or_default("media", "jitter_min_frames", 2);
        
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        logger.info(&format!("Init: initial_delay={:?}", initial_delay));
        Self {
            buffer: VecDeque::with_capacity(max_capacity),
            min_frames,
            max_capacity,
            buffering: true,
            buffering_start: None,
            initial_delay,
            total_pushes: 0,
            total_pops: 0,
            total_drops: 0,
        }
    }

    pub fn push(&mut self, frame: FrameRgb8) {
        self.total_pushes += 1;
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");

        // iniciar buffering
        if self.buffering_start.is_none() {
            self.buffering_start = Some(Instant::now());
            logger.info(&format!(
                "buffering iniciado, esperando {:?}",
                self.initial_delay
            ));
        }

        // descartar el mas viejo si esta lleno
        if self.buffer.len() >= self.max_capacity {
            self.buffer.pop_front();
            self.total_drops += 1;
            logger.info(&format!(
                "overflow, descartado el mas viejo (descarte #{})",
                self.total_drops
            ));
        }

        self.buffer.push_back(frame);
    }

    /// obtener el proximo frame si esta listo
    pub fn pop(&mut self) -> Option<FrameRgb8> {
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        // en fase de buffering?
        if self.buffering {
            if let Some(start) = self.buffering_start {
                let elapsed = start.elapsed();
                let have_enough = self.buffer.len() >= self.min_frames;
                let delay_passed = elapsed >= self.initial_delay;

                if have_enough && delay_passed {
                    self.buffering = false;
                    logger.info(&format!(
                        "buffering completo: {} frames, {:?} transcurridos",
                        self.buffer.len(),
                        elapsed
                    ));
                } else {
                    return None;
                }
            } else {
                return None;
            }
        }

        // obtener frame
        if let Some(frame) = self.buffer.pop_front() {
            self.total_pops += 1;

            // underrun?
            if self.buffer.is_empty() {
                logger.info("underrun, re-buffering");
                self.buffering = true;
                self.buffering_start = None;
            }

            return Some(frame);
        }

        None
    }

    /// stats del buffer: (pushes, pops, drops, tamano_actual)
    pub fn get_stats(&self) -> (u64, u64, u64, usize) {
        (
            self.total_pushes,
            self.total_pops,
            self.total_drops,
            self.buffer.len(),
        )
    }

    /// cantidad actual de frames en el buffer
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }
}
