use crate::rtp::rtp::RtpHeader;

pub struct OpusRtpPacketizer {
    payload_type: u8,
    sequence_number: u16,
    ssrc: u32,
    timestamp: u32,
}

impl OpusRtpPacketizer {
    pub fn new(payload_type: u8, ssrc: u32) -> Self {
        Self {
            payload_type,
            sequence_number: 0,
            ssrc,
            timestamp: 0,
        }
    }

    /// Empaqueta un frame de Opus en RTP.
    /// Opus timestamp incrementa 960 por frame de 20ms a 48kHz
    pub fn packetize(&mut self, opus_data: &[u8]) -> Vec<u8> {
        let header = RtpHeader {
            version: 2,
            padding: false,
            extension: false,
            marker: true, // true por defecto va
            payload_type: self.payload_type,
            sequence_number: self.sequence_number,
            timestamp: self.timestamp,
            ssrc: self.ssrc,
        };

        self.sequence_number = self.sequence_number.wrapping_add(1);
        self.timestamp = self.timestamp.wrapping_add(960); // 48000Hz * 0.02s = 960 samples

        let mut packet = header.to_bytes().to_vec();
        packet.extend_from_slice(opus_data);
        packet
    }
}