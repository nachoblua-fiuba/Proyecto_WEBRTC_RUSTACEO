use super::rtp::RtpHeader;
use crate::config::utils::load_usize_or_default;
use crate::logger::logger::Logger;

// re-export para backwards compatibility
pub use super::rtp::parse_rtp_packet;

/// H.264 RTP Packetizer
pub struct H264RtpPacketizer {
    mtu: usize,
    payload_type: u8,
    sequence_number: u16,
    ssrc: u32,
    enable_aggregation: bool,
    aggregation_threshold: usize,
}

impl H264RtpPacketizer {
    pub fn new(mtu: usize, payload_type: u8) -> Self {
        let aggregation_threshold = load_usize_or_default("rtp", "aggregation_threshold", 500);
        
        Self {
            mtu,
            payload_type,
            sequence_number: 0,
            ssrc: rand::random::<u32>(),
            enable_aggregation: true,
            aggregation_threshold,
        }
    }

    pub fn packetize(&mut self, encoded_data: &[u8], timestamp: u32) -> Vec<Vec<u8>> {
        let mut packets = Vec::new();
        let nal_units: Vec<&[u8]> = openh264::nal_units(encoded_data)
            .map(|nal| {
                if nal.len() >= 3 && nal[0..3] == [0x00, 0x00, 0x01] {
                    &nal[3..]
                } else {
                    nal
                }
            })
            .collect();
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

            if nal_unit.len() <= self.mtu {
                if self.enable_aggregation
                    && nal_unit.len() <= self.aggregation_threshold
                    && !is_last_in_frame
                {
                    pending_aggregation.push(nal_unit);

                    // Checkear si el aggregation buffer se esta llenando
                    let total_size: usize = pending_aggregation
                        .iter()
                        .map(|n| n.len() + 2) // +2 para size field
                        .sum();

                    if total_size + 1 >= self.mtu {
                        // +1 STAP-A header
                        packets.extend(self.flush_aggregation(
                            &mut pending_aggregation,
                            timestamp,
                            false,
                        ));
                    }
                } else {
                    // flushear cualquier agregacion pendiente
                    if !pending_aggregation.is_empty() {
                        packets.extend(self.flush_aggregation(
                            &mut pending_aggregation,
                            timestamp,
                            false,
                        ));
                    }
                    // unidad NAL individual
                    packets.push(self.create_single_nal_packet(
                        nal_unit,
                        timestamp,
                        is_last_in_frame,
                    ));
                }
            } else {
                // necesita fragmentacion
                if !pending_aggregation.is_empty() {
                    packets.extend(self.flush_aggregation(
                        &mut pending_aggregation,
                        timestamp,
                        false,
                    ));
                }
                packets.extend(self.fragment_nal_unit(nal_unit, timestamp, is_last_in_frame));
            }
        }

        // flushear cualquier agregacion que haya quedado pendiente al final
        if !pending_aggregation.is_empty() {
            let is_last = true;
            packets.extend(self.flush_aggregation(&mut pending_aggregation, timestamp, is_last));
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

    fn flush_aggregation(
        &mut self,
        pending: &mut Vec<&[u8]>,
        timestamp: u32,
        is_last: bool,
    ) -> Vec<Vec<u8>> {
        if pending.is_empty() {
            return Vec::new();
        }

        // si solamente contiene una unidad NAL, enviarla como paquete single
        if pending.len() == 1 {
            let nal = pending.remove(0);
            return vec![self.create_single_nal_packet(nal, timestamp, is_last)];
        }

        // crear paquete STAP-A
        let max_nri = pending
            .iter()
            .map(|n| (n[0] >> 5) & 0x03)
            .max()
            .unwrap_or(0);

        let stap_header = (max_nri << 5) | 24;

        // tamano total
        let payload_size: usize = 1 + pending.iter().map(|n| 2 + n.len()).sum::<usize>();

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
        let mut packet = Vec::with_capacity(12 + payload_size);
        packet.extend_from_slice(&header_bytes);
        packet.push(stap_header);

        // agregar a cada unidad NAL un prefijo de tamano de 2 bytes
        for nal in pending.iter() {
            let size = nal.len() as u16;
            packet.extend_from_slice(&size.to_be_bytes());
            packet.extend_from_slice(nal);
        }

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
