//! RTCP Statistics tracking for sender and receiver metrics.
//!
//! This module provides statistics collection and tracking for RTP streams,
//! including jitter calculation, packet loss tracking, and RTT estimation.

use super::rtcp::{get_ntp_timestamp, ReportBlock, Rtcp, SenderInfo};
use std::sync::mpsc::Sender;
use std::time::Instant;

// ========== STATS SNAPSHOT ==========

/// Snapshot of statistics for monitoring/logging
#[derive(Debug, Clone)]
pub struct RtcpStats {
    pub timestamp: Instant,
    pub local_ssrc: u32,
    pub remote_ssrc: u32,

    // Sender stats (what we sent)
    pub packets_sent: u32,
    pub octets_sent: u32,

    // Receiver stats (what we received from remote)
    pub packets_received: u32,
    pub packets_lost: u32,
    pub fraction_lost: f32, // As percentage
    pub jitter_ms: f32,     // Jitter in milliseconds
    pub highest_seq_received: u32,

    // RTT calculation (from RR feedback about our stream)
    pub rtt_ms: Option<f32>,

    // Stats about remote's transmission (from their SR)
    pub remote_packets_sent: Option<u32>,
    pub remote_octets_sent: Option<u32>,
}

impl std::fmt::Display for RtcpStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[RTCP Stats] Local SSRC: {:08X} | Remote SSRC: {:08X}\n\
             [Sending]   Packets: {} | Octets: {}\n\
             [Receiving] Packets: {} | Lost: {} ({:.1}%) | Jitter: {:.2}ms | Highest Seq: {}\n\
             [RTT]       {}",
            self.local_ssrc,
            self.remote_ssrc,
            self.packets_sent,
            self.octets_sent,
            self.packets_received,
            self.packets_lost,
            self.fraction_lost * 100.0,
            self.jitter_ms,
            self.highest_seq_received,
            self.rtt_ms
                .map(|rtt| format!("{:.2}ms", rtt))
                .unwrap_or_else(|| "N/A".to_string())
        )
    }
}

// ========== SENDER STATS ==========

/// Tracks sender statistics for SR generation
#[derive(Debug, Clone)]
pub struct SenderStats {
    pub ssrc: u32,
    pub packet_count: u32,
    pub octet_count: u32,
    pub last_rtp_timestamp: u32,
    pub start_time: Instant,
}

impl SenderStats {
    pub fn new(ssrc: u32) -> Self {
        Self {
            ssrc,
            packet_count: 0,
            octet_count: 0,
            last_rtp_timestamp: 0,
            start_time: Instant::now(),
        }
    }

    pub fn record_packet(&mut self, rtp_timestamp: u32, payload_size: usize) {
        self.packet_count += 1;
        self.octet_count += payload_size as u32;
        self.last_rtp_timestamp = rtp_timestamp;
    }

    pub fn create_sender_info(&self, rtp_timestamp: u32) -> SenderInfo {
        SenderInfo {
            ntp_timestamp: get_ntp_timestamp(),
            rtp_timestamp,
            packet_count: self.packet_count,
            octet_count: self.octet_count,
        }
    }
}

// ========== RECEIVER STATS ==========

/// Tracks receiver statistics for RR generation
#[derive(Debug, Clone)]
pub struct ReceiverStats {
    pub ssrc: u32,             // SSRC of the source we're receiving from
    pub base_seq: Option<u32>, // First sequence number received
    pub highest_seq: u32,      // Highest sequence number received
    pub packets_received: u32,
    pub packets_expected_prior: u32, // For interval loss calculation
    pub packets_received_prior: u32, // For interval loss calculation
    pub jitter: f64,                 // Interarrival jitter (in timestamp units)
    pub last_sr_ntp: u32,            // Middle 32 bits of NTP from last SR
    pub last_sr_received: Option<Instant>,

    // For jitter calculation
    last_rtp_timestamp: u32,
    last_arrival_time: Option<Instant>,

    // Clock rate for jitter conversion (90kHz for video)
    clock_rate: u32,
}

impl ReceiverStats {
    pub fn new(ssrc: u32, clock_rate: u32) -> Self {
        Self {
            ssrc,
            base_seq: None,
            highest_seq: 0,
            packets_received: 0,
            packets_expected_prior: 0,
            packets_received_prior: 0,
            jitter: 0.0,
            last_sr_ntp: 0,
            last_sr_received: None,
            last_rtp_timestamp: 0,
            last_arrival_time: None,
            clock_rate,
        }
    }

    /// Record an incoming RTP packet for statistics
    pub fn record_packet(&mut self, seq: u16, rtp_timestamp: u32) {
        let seq32 = seq as u32;

        // Initialize base sequence on first packet
        if self.base_seq.is_none() {
            self.base_seq = Some(seq32);
            self.highest_seq = seq32;
        }

        self.packets_received += 1;

        // Update highest sequence (handle wrap-around)
        let extended_seq = self.extend_sequence(seq);
        if extended_seq > self.highest_seq {
            self.highest_seq = extended_seq;
        }

        // Calculate jitter (RFC 3550 A.8 algorithm)
        self.update_jitter(rtp_timestamp);
    }

    /// Update jitter calculation based on RFC 3550 A.8
    fn update_jitter(&mut self, rtp_timestamp: u32) {
        let now = Instant::now();
        if let Some(last_arrival) = self.last_arrival_time {
            // D(i,j) = (Rj - Ri) - (Sj - Si)
            let arrival_diff_us = now.duration_since(last_arrival).as_micros() as i64;
            let arrival_diff_ts = (arrival_diff_us * self.clock_rate as i64) / 1_000_000;

            let ts_diff = rtp_timestamp.wrapping_sub(self.last_rtp_timestamp) as i64;

            let d = (arrival_diff_ts - ts_diff).abs() as f64;

            // J(i) = J(i-1) + (|D(i-1,i)| - J(i-1))/16
            self.jitter += (d - self.jitter) / 16.0;
        }

        self.last_rtp_timestamp = rtp_timestamp;
        self.last_arrival_time = Some(now);
    }

    /// Handle sequence number extension (16-bit to 32-bit)
    fn extend_sequence(&self, seq: u16) -> u32 {
        let seq32 = seq as u32;
        let cycles = self.highest_seq & 0xFFFF0000;

        if seq32 < (self.highest_seq & 0xFFFF) {
            // Possible wrap-around
            if (self.highest_seq & 0xFFFF) > 0xF000 && seq32 < 0x1000 {
                return cycles.wrapping_add(0x10000) | seq32;
            }
        }
        cycles | seq32
    }

    /// Record receiving a Sender Report from this source
    pub fn record_sr(&mut self, ntp_timestamp: u64) {
        // Store middle 32 bits of NTP timestamp for LSR field
        self.last_sr_ntp = ((ntp_timestamp >> 16) & 0xFFFFFFFF) as u32;
        self.last_sr_received = Some(Instant::now());
    }

    /// Calculate packets expected
    pub fn packets_expected(&self) -> u32 {
        self.base_seq
            .map(|base| self.highest_seq.saturating_sub(base).saturating_add(1))
            .unwrap_or(0)
    }

    /// Calculate cumulative packets lost
    pub fn cumulative_lost(&self) -> u32 {
        let expected = self.packets_expected();
        expected.saturating_sub(self.packets_received)
    }

    /// Calculate fraction lost since last report (8-bit fixed point, 0-255)
    fn fraction_lost(&mut self) -> u8 {
        let expected_now = self.packets_expected();
        let received_now = self.packets_received;

        let expected_interval = expected_now.saturating_sub(self.packets_expected_prior);
        let received_interval = received_now.saturating_sub(self.packets_received_prior);

        // Update priors for next interval
        self.packets_expected_prior = expected_now;
        self.packets_received_prior = received_now;

        if expected_interval == 0 {
            return 0;
        }

        let lost_interval = expected_interval.saturating_sub(received_interval);
        ((lost_interval * 256) / expected_interval).min(255) as u8
    }

    /// Generate a ReportBlock for this source
    pub fn to_report_block(&mut self) -> ReportBlock {
        // Calculate DLSR (delay since last SR in 1/65536 seconds)
        let dlsr = self
            .last_sr_received
            .map(|t| {
                let elapsed = t.elapsed().as_secs_f64();
                (elapsed * 65536.0) as u32
            })
            .unwrap_or(0);

        let fraction_lost = self.fraction_lost();
        let cumulative_lost = self.cumulative_lost().min(0x00FFFFFF); // 24-bit max

        ReportBlock {
            ssrc: self.ssrc,
            fraction_lost,
            cumulative_lost,
            highest_seq: self.highest_seq,
            jitter: self.jitter as u32,
            lsr: self.last_sr_ntp,
            dlsr,
        }
    }

    /// Get jitter in milliseconds
    pub fn jitter_ms(&self) -> f32 {
        (self.jitter * 1000.0 / self.clock_rate as f64) as f32
    }

    /// Get loss percentage
    pub fn loss_percentage(&self) -> f32 {
        let expected = self.packets_expected();
        if expected == 0 {
            return 0.0;
        }
        let lost = self.cumulative_lost();
        (lost as f32 / expected as f32) * 100.0
    }
}

// ========== COMBINED STATS TRACKER ==========

/// Combined stats tracker for bidirectional communication
#[derive(Debug)]
pub struct RtcpStatsTracker {
    pub local_ssrc: u32,
    pub remote_ssrc: u32,
    pub sender_stats: SenderStats,
    pub receiver_stats: ReceiverStats,

    // RTT calculation from received RR
    pub last_rtt_ms: Option<f32>,

    // Remote's sender info (from their SR)
    pub remote_sender_info: Option<SenderInfo>,

    // Channel to send stats for monitoring
    stats_sender: Option<Sender<RtcpStats>>,
}

impl RtcpStatsTracker {
    pub fn new(local_ssrc: u32, remote_ssrc: u32, stats_sender: Option<Sender<RtcpStats>>) -> Self {
        Self {
            local_ssrc,
            remote_ssrc,
            sender_stats: SenderStats::new(local_ssrc),
            receiver_stats: ReceiverStats::new(remote_ssrc, 90000), // 90kHz for video
            last_rtt_ms: None,
            remote_sender_info: None,
            stats_sender,
        }
    }

    /// Record an outgoing RTP packet
    pub fn record_sent_packet(&mut self, rtp_timestamp: u32, payload_size: usize) {
        self.sender_stats.record_packet(rtp_timestamp, payload_size);
    }

    /// Record an incoming RTP packet
    pub fn record_received_packet(&mut self, seq: u16, rtp_timestamp: u32) {
        self.receiver_stats.record_packet(seq, rtp_timestamp);
    }

    /// Process an incoming SR from remote peer
    pub fn process_incoming_sr(&mut self, sr: &Rtcp) {
        if let Some(ref sender_info) = sr.sender_info {
            self.receiver_stats.record_sr(sender_info.ntp_timestamp);
            self.remote_sender_info = Some(sender_info.clone());

            println!(
                "[RTCP] Received SR from {:08X}: {} packets, {} octets",
                sr.ssrc_emisor, sender_info.packet_count, sender_info.octet_count
            );
        }

        // Check if SR contains RR block about our stream (for RTT)
        for rb in &sr.report_blocks {
            if rb.ssrc == self.local_ssrc {
                self.calculate_rtt_from_report(rb);
            }
        }
    }

    /// Process an incoming RR from remote peer
    pub fn process_incoming_rr(&mut self, rr: &Rtcp) {
        for rb in &rr.report_blocks {
            if rb.ssrc == self.local_ssrc {
                self.calculate_rtt_from_report(rb);

                println!(
                    "[RTCP] Received RR about our stream: lost={} ({:.1}%), jitter={}",
                    rb.cumulative_lost,
                    (rb.fraction_lost as f32 / 256.0) * 100.0,
                    rb.jitter
                );
            }
        }
    }

    /// Calculate RTT from received report block
    fn calculate_rtt_from_report(&mut self, rb: &ReportBlock) {
        if rb.lsr == 0 || rb.dlsr == 0 {
            return;
        }

        // Get current NTP timestamp middle 32 bits
        let now_ntp = get_ntp_timestamp();
        let now_middle = ((now_ntp >> 16) & 0xFFFFFFFF) as u32;

        // RTT = A - LSR - DLSR
        // All values are in 1/65536 seconds
        let rtt_units = now_middle.wrapping_sub(rb.lsr).wrapping_sub(rb.dlsr);

        // Convert to milliseconds
        let rtt_ms = (rtt_units as f64 / 65536.0 * 1000.0) as f32;

        // Sanity check (RTT should be positive and reasonable)
        if rtt_ms > 0.0 && rtt_ms < 10000.0 {
            self.last_rtt_ms = Some(rtt_ms);
            println!("[RTCP] RTT calculated: {:.2}ms", rtt_ms);
        }
    }

    /// Generate an SR packet with RR block for the remote peer
    pub fn generate_sr(&mut self, current_rtp_timestamp: u32) -> Rtcp {
        let sender_info = self.sender_stats.create_sender_info(current_rtp_timestamp);
        let report_block = self.receiver_stats.to_report_block();

        Rtcp::nuevo_sr(self.local_ssrc, sender_info, vec![report_block])
    }

    /// Generate a standalone RR packet
    pub fn generate_rr(&mut self) -> Rtcp {
        let report_block = self.receiver_stats.to_report_block();
        Rtcp::nuevo_rr(self.local_ssrc, vec![report_block])
    }

    /// Create a stats snapshot and optionally send to monitoring channel
    pub fn snapshot_and_report(&self) -> RtcpStats {
        let stats = RtcpStats {
            timestamp: Instant::now(),
            local_ssrc: self.local_ssrc,
            remote_ssrc: self.remote_ssrc,
            packets_sent: self.sender_stats.packet_count,
            octets_sent: self.sender_stats.octet_count,
            packets_received: self.receiver_stats.packets_received,
            packets_lost: self.receiver_stats.cumulative_lost(),
            fraction_lost: self.receiver_stats.loss_percentage() / 100.0,
            jitter_ms: self.receiver_stats.jitter_ms(),
            highest_seq_received: self.receiver_stats.highest_seq,
            rtt_ms: self.last_rtt_ms,
            remote_packets_sent: self.remote_sender_info.as_ref().map(|si| si.packet_count),
            remote_octets_sent: self.remote_sender_info.as_ref().map(|si| si.octet_count),
        };

        // Send to monitoring channel if available
        if let Some(ref sender) = self.stats_sender {
            let _ = sender.send(stats.clone());
        }

        stats
    }
}
