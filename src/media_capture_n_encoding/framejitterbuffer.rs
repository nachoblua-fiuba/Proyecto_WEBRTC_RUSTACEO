use crate::config::utils::load_usize_or_default;
use crate::logger::logger::Logger;
use crate::media_capture_n_encoding::avsync::{SharedAVSync, SyncDecision};
use crate::media_capture_n_encoding::framergb8::FrameRgb8;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Frame with its RTP timestamp for sync purposes
pub struct TimestampedFrame {
    pub frame: FrameRgb8,
    pub rtp_timestamp: u32,
}

pub struct FrameJitterBuffer {
    buffer: VecDeque<TimestampedFrame>,
    min_frames: usize,
    max_capacity: usize,
    buffering: bool,
    buffering_start: Option<Instant>,
    initial_delay: Duration,

    // A/V sync manager (optional - if None, no sync is performed)
    avsync: Option<SharedAVSync>,

    // stats
    total_pushes: u64,
    total_pops: u64,
    total_drops: u64,
    total_sync_waits: u64,
    total_sync_drops: u64,
    // Adaptive buffering - tracks recent underruns to adjust min_frames
    recent_underruns: u32,
    last_underrun_check: Option<Instant>,
    // Grace period after buffering to prevent immediate sync drops
    buffering_grace_until: Option<Instant>,
    // Timestamp-based pacing
    last_displayed_rtp: Option<u32>,
    last_display_time: Option<Instant>,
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
            avsync: None,
            total_pushes: 0,
            total_pops: 0,
            total_drops: 0,
            total_sync_waits: 0,
            total_sync_drops: 0,
            recent_underruns: 0,
            last_underrun_check: None,
            buffering_grace_until: None,
            last_displayed_rtp: None,
            last_display_time: None,
        }
    }

    /// Create a new jitter buffer with A/V sync support
    pub fn with_avsync(initial_delay: Duration, avsync: SharedAVSync) -> Self {
        let mut buffer = Self::new(initial_delay);
        buffer.avsync = Some(avsync);
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        logger.info("A/V sync enabled");
        buffer
    }

    /// Push a frame with its RTP timestamp
    pub fn push_with_timestamp(&mut self, frame: FrameRgb8, rtp_timestamp: u32) {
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
            if self.total_drops % 10 == 1 {
                logger.info(&format!(
                    "overflow, descartado el mas viejo (descarte #{})",
                    self.total_drops
                ));
            }
        }

        self.buffer.push_back(TimestampedFrame { frame, rtp_timestamp });
    }

    /// Push a frame without timestamp (backwards compatibility)
    pub fn push(&mut self, frame: FrameRgb8) {
        self.push_with_timestamp(frame, 0);
    }

    /// Get the next frame if ready, considering A/V sync
    /// Returns (frame, should_wait_ms) where should_wait_ms is Some if we should wait
    pub fn pop_with_sync(&mut self) -> (Option<FrameRgb8>, Option<u64>) {
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        
        // en fase de buffering?
        if self.buffering {
            if let Some(start) = self.buffering_start {
                let elapsed = start.elapsed();
                let have_enough = self.buffer.len() >= self.min_frames;
                let delay_passed = elapsed >= self.initial_delay;

                if have_enough && delay_passed {
                    self.buffering = false;
                    // Set a grace period (200ms) where we won't drop frames for sync
                    // This allows the audio reference to stabilize
                    self.buffering_grace_until = Some(Instant::now() + Duration::from_millis(200));
                    logger.info(&format!(
                        "buffering completo: {} frames, {:?} transcurridos",
                        self.buffer.len(),
                        elapsed
                    ));
                } else {
                    return (None, None);
                }
            } else {
                return (None, None);
            }
        }

        // Check if we have a frame
        if self.buffer.is_empty() {
            return (None, None);
        }

        // Check if we're in the grace period after buffering
        let in_grace_period = self.buffering_grace_until
            .map(|t| Instant::now() < t)
            .unwrap_or(false);

        // Timestamp-based pacing: check if it's too early to display the next frame
        if let (Some(last_rtp), Some(last_time)) = (self.last_displayed_rtp, self.last_display_time) {
            if let Some(front) = self.buffer.front() {
                let current_rtp = front.rtp_timestamp;
                // Calculate time delta based on RTP timestamps (90kHz clock for video)
                let rtp_diff = current_rtp.wrapping_sub(last_rtp) as i32;
                if rtp_diff > 0 {
                    let expected_delay_ms = (rtp_diff as f64 / 90.0) as u64; // 90kHz -> ms
                    let elapsed_ms = last_time.elapsed().as_millis() as u64;
                    
                    if elapsed_ms < expected_delay_ms {
                        let wait_ms = expected_delay_ms - elapsed_ms;
                        // Only wait if reasonable (< 200ms) to avoid stuck frames
                        if wait_ms > 2 && wait_ms < 200 {
                            return (None, Some(wait_ms));
                        }
                    }
                }
            }
        }

        // Check sync decision if avsync is enabled
        // Use a loop to handle Drop decisions without recursive borrow issues
        loop {
            if self.buffer.is_empty() {
                return (None, None);
            }

            let sync_decision = if let Some(ref avsync) = self.avsync {
                if let Ok(sync_manager) = avsync.read() {
                    let front_ts = self.buffer.front().map(|f| f.rtp_timestamp).unwrap_or(0);
                    Some(sync_manager.get_sync_decision(front_ts))
                } else {
                    None
                }
            } else {
                None
            };

            match sync_decision {
                Some(SyncDecision::Wait(ms)) => {
                    // During grace period, don't wait - just play
                    if in_grace_period {
                        break;
                    }
                    self.total_sync_waits += 1;
                    if self.total_sync_waits % 100 == 1 {
                        logger.info(&format!(
                            "A/V sync: waiting {}ms for audio (wait #{})",
                            ms, self.total_sync_waits
                        ));
                    }
                    return (None, Some(ms));
                }
                Some(SyncDecision::Drop) => {
                    // During grace period, don't drop - just play
                    if in_grace_period {
                        break;
                    }
                    // Drop this frame - it's too late
                    self.buffer.pop_front();
                    self.total_sync_drops += 1;
                    if self.total_sync_drops % 10 == 1 {
                        logger.info(&format!(
                            "A/V sync: dropped late frame (drop #{})",
                            self.total_sync_drops
                        ));
                    }
                    // Loop continues to try next frame
                    continue;
                }
                Some(SyncDecision::Play) | None => {
                    // Good to play (or no avsync configured)
                    break;
                }
            }
        }

        // obtener frame
        if let Some(timestamped) = self.buffer.pop_front() {
            self.total_pops += 1;
            
            // Track this frame for timestamp-based pacing
            self.last_displayed_rtp = Some(timestamped.rtp_timestamp);
            self.last_display_time = Some(Instant::now());

            // Trigger underrun when buffer is empty
            if self.buffer.is_empty() {
                logger.info("underrun, re-buffering");
                self.buffering = true;
                self.buffering_start = None;
                
                // Adaptive buffering: track recent underruns
                self.recent_underruns += 1;
                let now = Instant::now();
                
                // Reset underrun counter every 10 seconds
                if let Some(last_check) = self.last_underrun_check {
                    if now.duration_since(last_check) > Duration::from_secs(10) {
                        // If we had many underruns, increase min_frames (up to max_capacity/2)
                        if self.recent_underruns > 5 && self.min_frames < self.max_capacity / 2 {
                            self.min_frames += 1;
                            logger.info(&format!(
                                "Adaptive buffer: increased min_frames to {} (had {} underruns)",
                                self.min_frames, self.recent_underruns
                            ));
                        }
                        self.recent_underruns = 0;
                        self.last_underrun_check = Some(now);
                    }
                } else {
                    self.last_underrun_check = Some(now);
                }
            }

            return (Some(timestamped.frame), None);
        }

        (None, None)
    }

    /// obtener el proximo frame si esta listo (backwards compatibility)
    pub fn pop(&mut self) -> Option<FrameRgb8> {
        let (frame, _wait) = self.pop_with_sync();
        frame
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

    /// Extended stats including sync info
    pub fn get_extended_stats(&self) -> (u64, u64, u64, u64, u64, usize) {
        (
            self.total_pushes,
            self.total_pops,
            self.total_drops,
            self.total_sync_waits,
            self.total_sync_drops,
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
