//! Audio/Video Synchronization using RTCP SR NTP↔RTP mappings
//!
//! This module implements lip-sync based on RFC 3550 RTCP Sender Reports.
//! It converts RTP timestamps from different clock rates (90kHz for video,
//! 48kHz for audio) to a common NTP time reference for synchronization.

use crate::logger::logger::Logger;
use std::sync::{Arc, RwLock};
use std::time::Instant;

/// Clock rates for RTP streams
pub const VIDEO_CLOCK_RATE: u32 = 90_000; // 90kHz for H.264 video
pub const AUDIO_CLOCK_RATE: u32 = 48_000; // 48kHz for Opus audio

/// NTP↔RTP mapping from an RTCP Sender Report
#[derive(Debug, Clone, Copy)]
pub struct SyncMapping {
    /// NTP timestamp from SR (64-bit: seconds since 1900 + fraction)
    pub ntp_timestamp: u64,
    /// RTP timestamp from SR
    pub rtp_timestamp: u32,
    /// Clock rate for this stream (90000 for video, 48000 for audio)
    pub clock_rate: u32,
    /// When this mapping was received (local time)
    pub received_at: Instant,
}

impl SyncMapping {
    pub fn new(ntp_timestamp: u64, rtp_timestamp: u32, clock_rate: u32) -> Self {
        Self {
            ntp_timestamp,
            rtp_timestamp,
            clock_rate,
            received_at: Instant::now(),
        }
    }

    /// Convert an RTP timestamp to NTP time using this mapping
    /// Formula: NTP_packet = NTP_sr + (RTP_packet - RTP_sr) / clock_rate
    /// Returns NTP time as f64 seconds (for easier comparison)
    pub fn rtp_to_ntp_seconds(&self, rtp_timestamp: u32) -> f64 {
        // Handle wraparound with signed arithmetic
        let rtp_diff = rtp_timestamp.wrapping_sub(self.rtp_timestamp) as i32;
        let seconds_diff = rtp_diff as f64 / self.clock_rate as f64;

        // Convert NTP timestamp to seconds
        let ntp_seconds = self.ntp_to_seconds();

        ntp_seconds + seconds_diff
    }

    /// Convert 64-bit NTP timestamp to seconds (f64)
    fn ntp_to_seconds(&self) -> f64 {
        let seconds = (self.ntp_timestamp >> 32) as f64;
        let fraction = (self.ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
        seconds + fraction
    }

    /// Check if this mapping is still valid (not too old)
    pub fn is_valid(&self, max_age_secs: u64) -> bool {
        self.received_at.elapsed().as_secs() < max_age_secs
    }
}

/// Manages A/V synchronization state for a call
#[derive(Debug)]
pub struct AVSyncManager {
    /// Mapping for remote video stream
    video_mapping: Option<SyncMapping>,
    /// Mapping for remote audio stream  
    audio_mapping: Option<SyncMapping>,
    /// Whether we have enough data to sync
    sync_ready: bool,
    /// Maximum age of mappings before they're considered stale (seconds)
    max_mapping_age_secs: u64,
    /// Current audio playout position in NTP time
    audio_playout_ntp: Option<f64>,
    /// Audio playout start time (local)
    audio_start_time: Option<Instant>,
    /// First audio NTP time received
    first_audio_ntp: Option<f64>,
    /// Last known audio RTP timestamp being played
    _last_audio_rtp: Option<u32>,
    /// When we received the last audio RTP update
    _last_audio_rtp_time: Option<Instant>,
    /// Debug mode - just log, don't affect playback
    debug_only: bool,
    /// Accumulated drift correction (updated when we get fresh SR)
    drift_correction_secs: f64,
    /// Last SR update time for drift tracking
    last_sr_time: Option<Instant>,
}

impl AVSyncManager {
    pub fn new() -> Self {
        Self {
            video_mapping: None,
            audio_mapping: None,
            sync_ready: false,
            max_mapping_age_secs: 30, // Mappings valid for 30 seconds
            audio_playout_ntp: None,
            audio_start_time: None,
            first_audio_ntp: None,
            _last_audio_rtp: None,
            _last_audio_rtp_time: None,
            debug_only: false, // SYNC ACTIVE - will make Wait/Drop decisions
            drift_correction_secs: 0.0,
            last_sr_time: None,
        }
    }
    
    /// Enable or disable debug-only mode (when true, always returns Play)
    pub fn set_debug_only(&mut self, debug: bool) {
        self.debug_only = debug;
    }

    /// Update the video sync mapping from an incoming SR
    pub fn update_video_mapping(&mut self, ntp_timestamp: u64, rtp_timestamp: u32) {
        let logger = Logger::new("AVSYNC", "media_call.log");
        let ntp_secs = {
            let seconds = (ntp_timestamp >> 32) as f64;
            let fraction = (ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
            seconds + fraction
        };
        self.video_mapping = Some(SyncMapping::new(ntp_timestamp, rtp_timestamp, VIDEO_CLOCK_RATE));
        logger.info(&format!(
            "VIDEO SR received: NTP=0x{:016X} ({:.3}s), RTP={}",
            ntp_timestamp, ntp_secs, rtp_timestamp
        ));
        self.check_sync_ready();
    }

    /// Update the audio sync mapping from an incoming SR
    pub fn update_audio_mapping(&mut self, ntp_timestamp: u64, rtp_timestamp: u32) {
        let logger = Logger::new("AVSYNC", "media_call.log");
        let ntp_secs = {
            let seconds = (ntp_timestamp >> 32) as f64;
            let fraction = (ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
            seconds + fraction
        };
        
        // Calculate drift correction if we have a previous reference
        if let (Some(first_ntp), Some(start_time)) = (self.first_audio_ntp, self.audio_start_time) {
            let elapsed = start_time.elapsed().as_secs_f64();
            let expected_ntp = first_ntp + elapsed + self.drift_correction_secs;
            let actual_ntp = ntp_secs;
            let drift = actual_ntp - expected_ntp;
            
            // Only apply correction if drift is significant (> 10ms) but not huge (< 500ms)
            if drift.abs() > 0.010 && drift.abs() < 0.500 {
                self.drift_correction_secs += drift;
                logger.info(&format!(
                    "AUDIO drift correction applied: {:.1}ms (total correction: {:.1}ms)",
                    drift * 1000.0, self.drift_correction_secs * 1000.0
                ));
            }
        }
        
        self.audio_mapping = Some(SyncMapping::new(ntp_timestamp, rtp_timestamp, AUDIO_CLOCK_RATE));
        self.last_sr_time = Some(Instant::now());
        logger.info(&format!(
            "AUDIO SR received: NTP=0x{:016X} ({:.3}s), RTP={}",
            ntp_timestamp, ntp_secs, rtp_timestamp
        ));
        
        // IMPORTANT: When we get an audio SR, also initialize audio playout tracking
        // This assumes audio is being played as it arrives (which is typical)
        if self.first_audio_ntp.is_none() {
            self.first_audio_ntp = Some(ntp_secs);
            self.audio_start_time = Some(Instant::now());
            logger.info(&format!("Audio playout tracking initialized at NTP={:.3}s", ntp_secs));
        }
        
        self.check_sync_ready();
    }

    /// Check if we have valid mappings for both streams
    fn check_sync_ready(&mut self) {
        let video_ok = self.video_mapping
            .as_ref()
            .map(|m| m.is_valid(self.max_mapping_age_secs))
            .unwrap_or(false);
        
        let audio_ok = self.audio_mapping
            .as_ref()
            .map(|m| m.is_valid(self.max_mapping_age_secs))
            .unwrap_or(false);

        let was_ready = self.sync_ready;
        self.sync_ready = video_ok && audio_ok;

        if self.sync_ready && !was_ready {
            let logger = Logger::new("AVSYNC", "media_call.log");
            logger.info("A/V sync is now ready - have mappings for both streams");
        }
    }

    /// Convert a video RTP timestamp to NTP time
    pub fn video_rtp_to_ntp(&self, rtp_timestamp: u32) -> Option<f64> {
        self.video_mapping
            .as_ref()
            .filter(|m| m.is_valid(self.max_mapping_age_secs))
            .map(|m| m.rtp_to_ntp_seconds(rtp_timestamp))
    }

    /// Convert an audio RTP timestamp to NTP time
    pub fn audio_rtp_to_ntp(&self, rtp_timestamp: u32) -> Option<f64> {
        self.audio_mapping
            .as_ref()
            .filter(|m| m.is_valid(self.max_mapping_age_secs))
            .map(|m| m.rtp_to_ntp_seconds(rtp_timestamp))
    }

    /// Update the current audio playout position
    /// Called when audio starts playing or periodically to update position
    pub fn update_audio_playout_position(&mut self, audio_rtp_timestamp: u32) {
        if let Some(ntp) = self.audio_rtp_to_ntp(audio_rtp_timestamp) {
            if self.first_audio_ntp.is_none() {
                self.first_audio_ntp = Some(ntp);
                self.audio_start_time = Some(Instant::now());
            }
            self.audio_playout_ntp = Some(ntp);
        }
    }

    /// Get current audio playout NTP time (interpolated from local clock with drift correction)
    pub fn get_current_audio_ntp(&self) -> Option<f64> {
        match (self.first_audio_ntp, self.audio_start_time) {
            (Some(first_ntp), Some(start_time)) => {
                let elapsed = start_time.elapsed().as_secs_f64();
                Some(first_ntp + elapsed + self.drift_correction_secs)
            }
            _ => self.audio_playout_ntp,
        }
    }

    /// Calculate the sync offset for a video frame
    /// Returns the time difference (in seconds) between video and audio
    /// Positive = video is ahead of audio (should wait)
    /// Negative = video is behind audio (might need to drop)
    pub fn calculate_video_sync_offset(&self, video_rtp_timestamp: u32) -> Option<f64> {
        let video_ntp = self.video_rtp_to_ntp(video_rtp_timestamp)?;
        let audio_ntp = self.get_current_audio_ntp()?;
        
        Some(video_ntp - audio_ntp)
    }

    /// Determine if a video frame should be displayed, waited, or dropped
    /// based on audio sync
    pub fn get_sync_decision(&self, video_rtp_timestamp: u32) -> SyncDecision {
        let logger = Logger::new("AVSYNC", "media_call.log");
        
        // If sync isn't ready, just play the video
        if !self.sync_ready {
            logger.debug(&format!(
                "Sync not ready - video_mapping: {}, audio_mapping: {}",
                self.video_mapping.is_some(),
                self.audio_mapping.is_some()
            ));
            return SyncDecision::Play;
        }

        let video_ntp = self.video_rtp_to_ntp(video_rtp_timestamp);
        let audio_ntp = self.get_current_audio_ntp();
        
        logger.debug(&format!(
            "SYNC DEBUG: video_rtp={}, video_ntp={:?}, audio_ntp={:?}, first_audio_ntp={:?}",
            video_rtp_timestamp, video_ntp, audio_ntp, self.first_audio_ntp
        ));

        match self.calculate_video_sync_offset(video_rtp_timestamp) {
            Some(offset) => {
                let offset_ms = offset * 1000.0;
                
                // Thresholds - more tolerant to reduce frame drops
                // Human perception tolerates ~120ms lip-sync error
                const MAX_AHEAD_MS: f64 = 80.0;   // If video is >80ms ahead, wait
                const MAX_BEHIND_MS: f64 = -150.0; // If video is >150ms behind, drop
                
                let decision = if offset_ms > MAX_AHEAD_MS {
                    SyncDecision::Wait((offset_ms - MAX_AHEAD_MS) as u64)
                } else if offset_ms < MAX_BEHIND_MS {
                    SyncDecision::Drop
                } else {
                    SyncDecision::Play
                };
                
                // Log every decision for debugging
                logger.debug(&format!(
                    "SYNC DECISION: offset={:.1}ms -> {:?}{}",
                    offset_ms, decision,
                    if self.debug_only { " (DEBUG_ONLY - returning Play)" } else { "" }
                ));
                
                // In debug mode, always return Play to not affect playback
                if self.debug_only {
                    return SyncDecision::Play;
                }
                
                decision
            }
            None => {
                logger.debug("No sync offset available, playing");
                SyncDecision::Play // No sync data, just play
            }
        }
    }

    /// Check if sync is ready
    pub fn is_sync_ready(&self) -> bool {
        self.sync_ready
    }

    /// Get sync status for logging
    pub fn get_sync_status(&self) -> String {
        format!(
            "AVSync: ready={}, video_mapping={}, audio_mapping={}",
            self.sync_ready,
            self.video_mapping.is_some(),
            self.audio_mapping.is_some()
        )
    }
}

impl Default for AVSyncManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Decision for what to do with a video frame based on sync
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SyncDecision {
    /// Play the frame now
    Play,
    /// Wait this many milliseconds before playing
    Wait(u64),
    /// Drop the frame (too late)
    Drop,
}

/// Thread-safe wrapper for AVSyncManager
pub type SharedAVSync = Arc<RwLock<AVSyncManager>>;

/// Create a new shared AVSyncManager
pub fn create_shared_avsync() -> SharedAVSync {
    Arc::new(RwLock::new(AVSyncManager::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rtp_to_ntp_conversion() {
        // Simulate an SR with NTP = 1000.0 seconds, RTP = 90000
        let mapping = SyncMapping::new(
            1000u64 << 32, // NTP seconds = 1000
            90000,         // RTP timestamp
            90000,         // Video clock rate
        );

        // RTP 90000 -> should be NTP 1000.0
        let ntp = mapping.rtp_to_ntp_seconds(90000);
        assert!((ntp - 1000.0).abs() < 0.001);

        // RTP 180000 (1 second later at 90kHz) -> should be NTP 1001.0
        let ntp = mapping.rtp_to_ntp_seconds(180000);
        assert!((ntp - 1001.0).abs() < 0.001);

        // RTP 45000 (0.5 seconds earlier) -> should be NTP 999.5
        let ntp = mapping.rtp_to_ntp_seconds(45000);
        assert!((ntp - 999.5).abs() < 0.001);
    }

    #[test]
    fn test_audio_video_sync() {
        let mut sync = AVSyncManager::new();

        // Both streams report SR at the same NTP time (1000.0)
        // Video RTP = 90000, Audio RTP = 48000
        sync.update_video_mapping(1000u64 << 32, 90000);
        sync.update_audio_mapping(1000u64 << 32, 48000);

        assert!(sync.is_sync_ready());

        // Video frame at RTP 90000 and Audio at RTP 48000 should be synced
        let video_ntp = sync.video_rtp_to_ntp(90000).unwrap();
        let audio_ntp = sync.audio_rtp_to_ntp(48000).unwrap();
        assert!((video_ntp - audio_ntp).abs() < 0.001);

        // Video frame 1 second later (RTP 180000) 
        // Audio 1 second later (RTP 96000)
        let video_ntp = sync.video_rtp_to_ntp(180000).unwrap();
        let audio_ntp = sync.audio_rtp_to_ntp(96000).unwrap();
        assert!((video_ntp - audio_ntp).abs() < 0.001);
    }
}
