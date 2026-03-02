use super::rtp::RtpHeader;
use crate::config::utils::load_usize_or_default;
use crate::logging::logger::Logger;

// re-export para backwards compatibility
pub use super::rtp::parse_rtp_packet;

/// empaquetador de video h264 en paquetes rtp
pub struct H264RtpPacketizer {
    mtu: usize,
    payload_type: u8,
    sequence_number: u16,
    ssrc: u32,
    enable_aggregation: bool,
    aggregation_threshold: usize,
}

impl H264RtpPacketizer {
    /// crea un nuevo packetizer con mtu, tipo de payload y ssrc
    pub fn new(mtu: usize, payload_type: u8, ssrc: u32) -> Self {
        let aggregation_threshold = load_usize_or_default("rtp", "aggregation_threshold", 500);

        Self {
            mtu,
            payload_type,
            sequence_number: 0,
            ssrc,
            enable_aggregation: true,
            aggregation_threshold,
        }
    }

    fn extract_nal_units(encoded_data: &[u8]) -> Vec<&[u8]> {
        openh264::nal_units(encoded_data)
            .map(|nal| {
                if nal.len() >= 3 && nal[0..3] == [0x00, 0x00, 0x01] {
                    &nal[3..]
                } else {
                    nal
                }
            })
            .collect()
    }

    fn aggregation_buffer_size(pending: &[&[u8]]) -> usize {
        pending.iter().map(|n| n.len() + 2).sum::<usize>() + 1
    }

    fn should_aggregate(&self, nal_unit: &[u8], is_last_in_frame: bool) -> bool {
        self.enable_aggregation && nal_unit.len() <= self.aggregation_threshold && !is_last_in_frame
    }

    fn process_nal_unit<'a>(
        &mut self,
        nal_unit: &'a [u8],
        is_last_in_frame: bool,
        pending_aggregation: &mut Vec<&'a [u8]>,
        timestamp: u32,
        packets: &mut Vec<Vec<u8>>,
    ) {
        if nal_unit.len() <= self.mtu {
            if self.should_aggregate(nal_unit, is_last_in_frame) {
                pending_aggregation.push(nal_unit);
                if Self::aggregation_buffer_size(pending_aggregation) >= self.mtu {
                    packets.extend(self.flush_aggregation(pending_aggregation, timestamp, false));
                }
            } else {
                self.flush_pending_and_send_single(
                    pending_aggregation,
                    timestamp,
                    nal_unit,
                    is_last_in_frame,
                    packets,
                );
            }
        } else {
            packets.extend(self.flush_aggregation(pending_aggregation, timestamp, false));
            packets.extend(self.fragment_nal_unit(nal_unit, timestamp, is_last_in_frame));
        }
    }

    fn flush_pending_and_send_single(
        &mut self,
        pending: &mut Vec<&[u8]>,
        timestamp: u32,
        nal_unit: &[u8],
        is_last: bool,
        packets: &mut Vec<Vec<u8>>,
    ) {
        packets.extend(self.flush_aggregation(pending, timestamp, false));
        packets.push(self.create_single_nal_packet(nal_unit, timestamp, is_last));
    }

    /// empaqueta datos h264 codificados en paquetes rtp
    pub fn packetize(&mut self, encoded_data: &[u8], timestamp: u32) -> Vec<Vec<u8>> {
        let mut packets = Vec::new();
        let nal_units = Self::extract_nal_units(encoded_data);

        let logger = Logger::new("PACKETIZER", "rtp.log");
        logger.info(&format!(
            "H264RtpPacketizer: encontró {} NAL units",
            nal_units.len()
        ));

        if nal_units.is_empty() {
            return packets;
        }

        let mut pending_aggregation: Vec<&[u8]> = Vec::new();
        let total_nals = nal_units.len();

        for (idx, nal_unit) in nal_units.iter().enumerate() {
            let is_last_in_frame = idx == total_nals - 1;
            self.process_nal_unit(
                nal_unit,
                is_last_in_frame,
                &mut pending_aggregation,
                timestamp,
                &mut packets,
            );
        }

        if !pending_aggregation.is_empty() {
            packets.extend(self.flush_aggregation(&mut pending_aggregation, timestamp, true));
        }

        packets
    }

    fn create_single_nal_packet(
        &mut self,
        nal_unit: &[u8],
        timestamp: u32,
        is_last: bool,
    ) -> Vec<u8> {
        let header = RtpHeader {
            version: 2,
            padding: false,
            extension: false,
            marker: is_last,
            payload_type: self.payload_type,
            sequence_number: self.sequence_number,
            timestamp,
            ssrc: self.ssrc,
        };

        self.sequence_number = self.sequence_number.wrapping_add(1);

        let header_bytes = header.to_bytes();
        let mut packet = Vec::with_capacity(12 + nal_unit.len());
        packet.extend_from_slice(&header_bytes);
        packet.extend_from_slice(nal_unit);
        packet
    }

    fn fragment_nal_unit(
        &mut self,
        nal_unit: &[u8],
        timestamp: u32,
        is_last_nal: bool,
    ) -> Vec<Vec<u8>> {
        let mut packets = Vec::new();

        // header de unidad NAL, primer byte
        let nal_header = nal_unit[0];
        let nal_type = nal_header & 0x1F;
        let nri = (nal_header >> 5) & 0x03;

        // FU indicator: F(1), NRI(2), Type=28(5)
        let fu_indicator = (nri << 5) | 28;

        // calcular tamano del payload
        let payload_size = self.mtu - 2;

        // fragmentar unidad NAL
        let nal_payload = &nal_unit[1..];
        let fragments: Vec<&[u8]> = nal_payload.chunks(payload_size).collect();

        for (i, fragment) in fragments.iter().enumerate() {
            let is_first = i == 0;
            let is_last_fragment = i == fragments.len() - 1;

            // FU header: S(1), E(1), R(1), Type(5)
            let fu_header = ((is_first as u8) << 7) | ((is_last_fragment as u8) << 6) | nal_type;

            let header = RtpHeader {
                version: 2,
                padding: false,
                extension: false,
                marker: is_last_fragment && is_last_nal,
                payload_type: self.payload_type,
                sequence_number: self.sequence_number,
                timestamp,
                ssrc: self.ssrc,
            };

            self.sequence_number = self.sequence_number.wrapping_add(1);

            let header_bytes = header.to_bytes();
            let mut packet = Vec::with_capacity(12 + 2 + fragment.len());
            packet.extend_from_slice(&header_bytes);
            packet.push(fu_indicator);
            packet.push(fu_header);
            packet.extend_from_slice(fragment);

            packets.push(packet);
        }

        packets
    }

    fn compute_stap_header(pending: &[&[u8]]) -> u8 {
        let max_nri = pending
            .iter()
            .map(|n| (n[0] >> 5) & 0x03)
            .max()
            .unwrap_or(0);
        (max_nri << 5) | 24
    }

    fn build_stap_a_payload(pending: &[&[u8]]) -> Vec<u8> {
        let mut payload = Vec::new();
        for nal in pending.iter() {
            let size = nal.len() as u16;
            payload.extend_from_slice(&size.to_be_bytes());
            payload.extend_from_slice(nal);
        }
        payload
    }

    fn create_stap_a_packet(
        &mut self,
        pending: &[&[u8]],
        timestamp: u32,
        is_last: bool,
    ) -> Vec<u8> {
        let stap_header = Self::compute_stap_header(pending);
        let stap_payload = Self::build_stap_a_payload(pending);
        let payload_size = 1 + stap_payload.len();

        let header = RtpHeader {
            version: 2,
            padding: false,
            extension: false,
            marker: is_last,
            payload_type: self.payload_type,
            sequence_number: self.sequence_number,
            timestamp,
            ssrc: self.ssrc,
        };
        self.sequence_number = self.sequence_number.wrapping_add(1);

        let mut packet = Vec::with_capacity(12 + payload_size);
        packet.extend_from_slice(&header.to_bytes());
        packet.push(stap_header);
        packet.extend_from_slice(&stap_payload);
        packet
    }

    fn flush_aggregation(
        &mut self,
        pending: &mut Vec<&[u8]>,
        timestamp: u32,
        is_last: bool,
    ) -> Vec<Vec<u8>> {
        if pending.is_empty() {
            return Vec::new();
        }

        if pending.len() == 1 {
            let nal = pending.remove(0);
            return vec![self.create_single_nal_packet(nal, timestamp, is_last)];
        }

        let packet = self.create_stap_a_packet(pending, timestamp, is_last);
        pending.clear();
        vec![packet]
    }
}

/// depacketizar un payload RTP de H.264, manejando paquetes de agregacion STAP-A.
/// devuelve una lista de unidades NAL extraidas del payload.
pub fn depacketize_rtp_payload(payload: &[u8]) -> Vec<Vec<u8>> {
    if payload.is_empty() {
        return Vec::new();
    }

    let nal_type = payload[0] & 0x1F;

    match nal_type {
        // unidad NAL individual (tipos 1-23)
        1..=23 => vec![payload.to_vec()],

        // STAP-A (tipo 24) - agregar multiples unidades NAL
        24 => {
            let mut nals = Vec::new();
            let mut offset = 1;

            while offset + 2 <= payload.len() {
                let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;

                if offset + size <= payload.len() {
                    nals.push(payload[offset..offset + size].to_vec());
                    offset += size;
                } else {
                    break;
                }
            }
            nals
        }
        28 => Vec::new(),

        _ => Vec::new(),
    }
}
