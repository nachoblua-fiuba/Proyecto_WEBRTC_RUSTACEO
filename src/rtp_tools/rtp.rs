/// tamano del header rtp en bytes
pub const RTP_HEADER_SIZE: usize = 12;

/// header de un paquete rtp
#[derive(Debug, Clone)]
pub struct RtpHeader {
    /// version rtp (siempre 2)
    pub version: u8,
    /// flag de padding
    pub padding: bool,
    /// flag de extension
    pub extension: bool,
    /// bit marcador
    pub marker: bool,
    /// tipo de payload
    pub payload_type: u8,
    /// numero de secuencia
    pub sequence_number: u16,
    /// timestamp
    pub timestamp: u32,
    /// identificador de fuente de sincronizacion
    pub ssrc: u32,
}

impl RtpHeader {
    /// crea un nuevo header rtp con los campos especificados
    pub fn new(
        payload_type: u8,
        sequence_number: u16,
        timestamp: u32,
        ssrc: u32,
        marker: bool,
    ) -> Self {
        Self {
            version: 2,
            padding: false,
            extension: false,
            marker,
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
        }
    }

    /// serializa el header a bytes
    pub fn to_bytes(&self) -> [u8; RTP_HEADER_SIZE] {
        let mut header = [0u8; RTP_HEADER_SIZE];

        // byte 0: V(2), P(1), X(1), CC(4)
        header[0] =
            (self.version << 6) | ((self.padding as u8) << 5) | ((self.extension as u8) << 4);

        // byte 1: M(1), PT(7)
        header[1] = ((self.marker as u8) << 7) | (self.payload_type & 0x7F);

        // bytes 2-3: numero de secuencia
        header[2..4].copy_from_slice(&self.sequence_number.to_be_bytes());

        // bytes 4-7: timestamp
        header[4..8].copy_from_slice(&self.timestamp.to_be_bytes());

        // bytes 8-11: SSRC
        header[8..12].copy_from_slice(&self.ssrc.to_be_bytes());

        header
    }

    /// parsea un header rtp desde bytes
    pub fn from_bytes(data: &[u8]) -> Option<Self> {
        if data.len() < RTP_HEADER_SIZE {
            return None;
        }

        let version = (data[0] >> 6) & 0x03;
        if version != 2 {
            return None;
        }

        Some(Self {
            version,
            padding: (data[0] & 0x20) != 0,
            extension: (data[0] & 0x10) != 0,
            marker: (data[1] & 0x80) != 0,
            payload_type: data[1] & 0x7F,
            sequence_number: u16::from_be_bytes([data[2], data[3]]),
            timestamp: u32::from_be_bytes([data[4], data[5], data[6], data[7]]),
            ssrc: u32::from_be_bytes([data[8], data[9], data[10], data[11]]),
        })
    }
}

/// informacion parseada de un paquete rtp
#[derive(Debug, Clone)]
pub struct RtpPacketInfo {
    /// numero de secuencia
    pub sequence_number: u16,
    /// timestamp
    pub timestamp: u32,
    /// bit marcador
    pub marker: bool,
    /// tipo de payload
    pub payload_type: u8,
    /// ssrc
    pub ssrc: u32,
    /// datos del payload
    pub payload: Vec<u8>,
}

/// parsea un paquete rtp completo
pub fn parse_rtp_packet(data: &[u8]) -> Option<RtpPacketInfo> {
    if data.len() < RTP_HEADER_SIZE {
        return None;
    }

    let header = RtpHeader::from_bytes(data)?;
    let payload = data[RTP_HEADER_SIZE..].to_vec();

    Some(RtpPacketInfo {
        sequence_number: header.sequence_number,
        timestamp: header.timestamp,
        marker: header.marker,
        payload_type: header.payload_type,
        ssrc: header.ssrc,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rtp_header_roundtrip() {
        let header = RtpHeader::new(96, 0x1234, 0xFEDCBA98, 0xAAAAAAAA, true);

        let bytes = header.to_bytes();
        assert_eq!(bytes.len(), 12);

        let parsed = RtpHeader::from_bytes(&bytes).unwrap();
        assert_eq!(parsed.version, 2);
        assert_eq!(parsed.payload_type, 96);
        assert_eq!(parsed.sequence_number, 0x1234);
        assert_eq!(parsed.timestamp, 0xFEDCBA98);
        assert_eq!(parsed.ssrc, 0xAAAAAAAA);
        assert!(parsed.marker);
    }

    #[test]
    fn test_parse_rtp_packet() {
        let header = RtpHeader::new(96, 100, 3000, 0x12345678, false);
        let mut packet = header.to_bytes().to_vec();
        packet.extend_from_slice(&[0x01, 0x02, 0x03, 0x04]);

        let info = parse_rtp_packet(&packet).unwrap();
        assert_eq!(info.sequence_number, 100);
        assert_eq!(info.timestamp, 3000);
        assert_eq!(info.ssrc, 0x12345678);
        assert!(!info.marker);
        assert_eq!(info.payload, vec![0x01, 0x02, 0x03, 0x04]);
    }

    #[test]
    fn test_rtp_header_too_short() {
        let short_data = [0u8; 10];
        assert!(RtpHeader::from_bytes(&short_data).is_none());
        assert!(parse_rtp_packet(&short_data).is_none());
    }
}
