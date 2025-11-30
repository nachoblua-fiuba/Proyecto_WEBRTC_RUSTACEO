use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use super::encodedframergb8::EncodedFrame;
use crate::rtp;

/// Config para el RTP frame assembler
#[derive(Clone)]
pub struct FrameAssemblerConfig {
    pub max_wait_time: Duration,
    pub max_frames_buffered: usize,
    pub max_seq_gap: u16,
}

impl Default for FrameAssemblerConfig {
    fn default() -> Self {
        Self {
            max_wait_time: Duration::from_millis(100),
            max_frames_buffered: 5,
            max_seq_gap: 100,
        }
    }
}

///single RTP packet with metadata
#[derive(Clone)]
struct RtpPacketInfo {
    sequence_number: u16,
    timestamp: u32,
    marker: bool,
    payload: Vec<u8>,
    received_at: Instant,
}

/// a frame being assembled
struct FrameInProgress {
    timestamp: u32,
    packets: BTreeMap<u16, RtpPacketInfo>,
    first_seq: u16,
    last_seq: Option<u16>,
    started_at: Instant,
    fu_buffer: Option<FuFragmentBuffer>,
}

/// Buffer for Fragmentation Unit (FU-A) reassembly
struct FuFragmentBuffer {
    data: Vec<u8>,
    first_seq: u16,
    reconstructed_header: u8,
}

impl FrameInProgress {
    fn new(timestamp: u32, first_seq: u16) -> Self {
        Self {
            timestamp,
            packets: BTreeMap::new(),
            first_seq,
            last_seq: None,
            started_at: Instant::now(),
            fu_buffer: None,
        }
    }

    fn is_complete(&self) -> bool {
        if let Some(last_seq) = self.last_seq {
            // Check if we have all packets from first_seq to last_seq
            let expected_count = seq_diff(self.first_seq, last_seq) + 1;
            self.packets.len() == expected_count as usize
        } else {
            false
        }
    }

    fn is_expired(&self, max_wait: Duration) -> bool {
        self.started_at.elapsed() > max_wait
    }

    fn has_significant_gaps(&self, max_gap: u16) -> bool {
        if self.packets.len() < 2 {
            return false;
        }

        let mut prev_seq: Option<u16> = None;
        for &seq in self.packets.keys() {
            if let Some(p) = prev_seq {
                if seq_diff(p, seq) > max_gap {
                    return true;
                }
            }
            prev_seq = Some(seq);
        }
        false
    }
}

/// frame assembler structure
pub struct RtpFrameAssembler {
    config: FrameAssemblerConfig,
    frames: VecDeque<FrameInProgress>,
    last_processed_seq: Option<u16>,
    stats: AssemblerStats,
}

#[derive(Default, Debug)]
pub struct AssemblerStats {
    pub frames_completed: u64,
    pub frames_discarded_timeout: u64,
    pub frames_discarded_gaps: u64,
    pub packets_received: u64,
    pub packets_reordered: u64,
    pub packets_too_late: u64,
}

impl RtpFrameAssembler {
    pub fn new(config: FrameAssemblerConfig) -> Self {
        Self {
            config,
            frames: VecDeque::new(),
            last_processed_seq: None,
            stats: AssemblerStats::default(),
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(FrameAssemblerConfig::default())
    }

    /// Add an RTP packet to the assembler
    /// Some(EncodedFrame) if a frame was completed
    pub fn add_packet(&mut self, rtp_packet: &[u8]) -> Option<(EncodedFrame, u32)> {
        self.stats.packets_received += 1;

        let rtp_info = rtp::h264rtp_packetizer::parse_rtp_packet(rtp_packet)?;

        let packet_info = RtpPacketInfo {
            sequence_number: rtp_info.sequence_number,
            timestamp: rtp_info.timestamp,
            marker: rtp_info.marker,
            payload: rtp_info.payload,
            received_at: Instant::now(),
        };

        if self.is_packet_too_late(&packet_info) {
            self.stats.packets_too_late += 1;
            println!(
                "[ASSEMBLER] Packet seq={} is too late, discarding",
                packet_info.sequence_number
            );
            return None;
        }

        if let Some(last_seq) = self.last_processed_seq {
            if is_seq_before(packet_info.sequence_number, last_seq) {
                self.stats.packets_reordered += 1;
            }
        }

        // Find or create the frame for this timestamp
        let frame_idx =
            self.find_or_create_frame(packet_info.timestamp, packet_info.sequence_number);

        // Add packet to the frame
        let frame = &mut self.frames[frame_idx];
        frame
            .packets
            .insert(packet_info.sequence_number, packet_info.clone());

        // Update last_seq if this is a marker packet
        if packet_info.marker {
            frame.last_seq = Some(packet_info.sequence_number);
        }

        self.last_processed_seq = Some(packet_info.sequence_number);

        // Clean up old frames
        self.cleanup_old_frames();

        // Check if any frames are ready
        self.try_extract_completed_frame()
    }

    /// Check if a packet arrived too late to be useful
    fn is_packet_too_late(&self, packet: &RtpPacketInfo) -> bool {
        // If we already have a complete frame with a later timestamp, this packet is too late
        for frame in &self.frames {
            if frame.timestamp < packet.timestamp && frame.is_complete() {
                return true;
            }
        }
        false
    }

    /// Find existing frame or create new one
    fn find_or_create_frame(&mut self, timestamp: u32, seq: u16) -> usize {
        // Try to find existing frame with this timestamp
        for (idx, frame) in self.frames.iter().enumerate() {
            if frame.timestamp == timestamp {
                return idx;
            }
        }

        // Create new frame
        if self.frames.len() >= self.config.max_frames_buffered {
            // Remove oldest incomplete frame
            if let Some(pos) = self.frames.iter().position(|f| !f.is_complete()) {
                println!(
                    "[ASSEMBLER] Buffer full, removing incomplete frame at timestamp {}",
                    self.frames[pos].timestamp
                );
                self.frames.remove(pos);
                self.stats.frames_discarded_gaps += 1;
            }
        }

        self.frames.push_back(FrameInProgress::new(timestamp, seq));
        self.frames.len() - 1
    }

    /// Clean up expired or problematic frames
    fn cleanup_old_frames(&mut self) {
        self.frames.retain(|frame| {
            if frame.is_expired(self.config.max_wait_time) {
                println!(
                    "[ASSEMBLER] Frame timeout (ts={}, waited {:?})",
                    frame.timestamp,
                    frame.started_at.elapsed()
                );
                self.stats.frames_discarded_timeout += 1;
                return false;
            }

            if frame.has_significant_gaps(self.config.max_seq_gap) {
                println!(
                    "[ASSEMBLER] Frame has significant gaps (ts={}), discarding",
                    frame.timestamp
                );
                self.stats.frames_discarded_gaps += 1;
                return false;
            }

            true
        });
    }

    /// Try to extract a completed frame
    fn try_extract_completed_frame(&mut self) -> Option<(EncodedFrame, u32)> {
        // Look for the oldest complete frame
        let complete_idx = self.frames.iter().position(|f| f.is_complete())?;

        let frame = self.frames.remove(complete_idx)?;
        self.stats.frames_completed += 1;

        println!(
            "[ASSEMBLER] ✓ Assembled complete frame (ts={}, {} packets, {:?} latency)",
            frame.timestamp,
            frame.packets.len(),
            frame.started_at.elapsed()
        );

        let copy_timestamp = frame.timestamp;

        Some((self.assemble_frame(frame), copy_timestamp))
    }

    /// Assemble the final frame from packets
    fn assemble_frame(&self, frame: FrameInProgress) -> EncodedFrame {
        let mut frame_nals: Vec<Vec<u8>> = Vec::new();
        let mut fu_buffer: Vec<u8> = Vec::new();

        // Process packets in sequence order
        for (_seq, packet) in frame.packets {
            let nal_type = packet.payload[0] & 0x1F;

            match nal_type {
                1..=23 => {
                    // Single NAL unit
                    frame_nals.push(packet.payload);
                }
                24 => {
                    // STAP-A (aggregation)
                    let nals = rtp::h264rtp_packetizer::depacketize_rtp_payload(&packet.payload);
                    frame_nals.extend(nals);
                }
                28 => {
                    // FU-A (fragmentation)
                    let fu_header = packet.payload[1];
                    let start = (fu_header & 0x80) != 0;
                    let end = (fu_header & 0x40) != 0;
                    let nal_type = fu_header & 0x1F;

                    if start {
                        fu_buffer.clear();
                        let fu_indicator = packet.payload[0];
                        let nri = (fu_indicator >> 5) & 0x03;
                        let reconstructed_header = (nri << 5) | nal_type;
                        fu_buffer.push(reconstructed_header);
                        fu_buffer.extend_from_slice(&packet.payload[2..]);
                    } else {
                        fu_buffer.extend_from_slice(&packet.payload[2..]);
                    }

                    if end {
                        frame_nals.push(fu_buffer.clone());
                        fu_buffer.clear();
                    }
                }
                _ => {
                    eprintln!("[ASSEMBLER] Unknown NAL type: {}", nal_type);
                }
            }
        }

        // Combine all NALs with start codes
        let mut frame_data = Vec::new();
        for nal in &frame_nals {
            frame_data.extend_from_slice(&[0x00, 0x00, 0x01]);
            frame_data.extend_from_slice(nal);
        }

        EncodedFrame {
            data: frame_data,
            dimensions: (1920, 1080),
        }
    }

    pub fn get_stats(&self) -> &AssemblerStats {
        &self.stats
    }

    pub fn reset_stats(&mut self) {
        self.stats = AssemblerStats::default();
    }
}

// Helper functions for sequence number arithmetic
fn seq_diff(seq1: u16, seq2: u16) -> u16 {
    seq2.wrapping_sub(seq1)
}

fn is_seq_before(seq1: u16, seq2: u16) -> bool {
    let diff = seq_diff(seq1, seq2);
    diff > 0 && diff < 32768
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_seq_diff() {
        assert_eq!(seq_diff(100, 105), 5);
        assert_eq!(seq_diff(65535, 0), 1);
        assert_eq!(seq_diff(65530, 5), 11);
    }

    #[test]
    fn test_is_seq_before() {
        assert!(is_seq_before(100, 105));
        assert!(!is_seq_before(105, 100));
        assert!(is_seq_before(65535, 0));
    }
}
