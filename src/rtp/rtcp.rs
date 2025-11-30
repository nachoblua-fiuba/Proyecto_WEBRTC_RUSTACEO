use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::logger::SimpleLogger;

/// Errores paquetes RTCP
#[derive(Debug, Clone, PartialEq)]
pub enum RtcpError {
    BufferCorto,
    TipoIncorrecto,
}

/// Get current NTP timestamp (64-bit: 32 bits seconds + 32 bits fraction)
pub fn get_ntp_timestamp() -> u64 {
    // NTP epoch is 1900-01-01, Unix epoch is 1970-01-01
    // Difference is 2208988800 seconds
    const NTP_UNIX_OFFSET: u64 = 2208988800;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);

    let ntp_seconds = now.as_secs() + NTP_UNIX_OFFSET;
    let ntp_fraction = ((now.subsec_nanos() as u64) << 32) / 1_000_000_000;

    (ntp_seconds << 32) | ntp_fraction
}

impl std::fmt::Display for RtcpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let logger = SimpleLogger::new("RtcpError", "videocall.log");
        match self {
            RtcpError::BufferCorto => {
                logger.error("Buffer demasiado corto para paquete RTCP válido");
                write!(f, "Buffer demasiado corto para paquete RTCP válido") 
            }
            RtcpError::TipoIncorrecto => {
                logger.error("Tipo de paquete RTCP no soportado");
                write!(f, "Tipo de paquete RTCP no soportado") 
            }
        }
    }
}

impl std::error::Error for RtcpError {}

/// Tipos de paquetes RTCP soportados
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RtcpPacketType {
    Sr = 200,   // Sender Report
    Rr = 201,   // Receiver Report
    Bye = 203,  // BYE
    Psfb = 206, // Payload-Specific Feedback (usado para PLI)
}

/// Información del emisor (Sender Info) en SR
#[derive(Debug, Clone, PartialEq)]
pub struct SenderInfo {
    pub ntp_timestamp: u64, // Timestamp NTP (32 bits segundos + 32 bits fracción)
    pub rtp_timestamp: u32, // Timestamp RTP
    pub packet_count: u32,  // Número de paquetes enviados
    pub octet_count: u32,   // Número de octetos enviados
}

impl SenderInfo {
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&self.ntp_timestamp.to_be_bytes());
        buffer.extend_from_slice(&self.rtp_timestamp.to_be_bytes());
        buffer.extend_from_slice(&self.packet_count.to_be_bytes());
        buffer.extend_from_slice(&self.octet_count.to_be_bytes());
        buffer
    }

    pub fn desde_bytes(buffer: &[u8]) -> Result<Self, RtcpError> {
        if buffer.len() < 20 {
            return Err(RtcpError::BufferCorto);
        }

        Ok(SenderInfo {
            ntp_timestamp: u64::from_be_bytes([
                buffer[0], buffer[1], buffer[2], buffer[3], buffer[4], buffer[5], buffer[6],
                buffer[7],
            ]),
            rtp_timestamp: u32::from_be_bytes([buffer[8], buffer[9], buffer[10], buffer[11]]),
            packet_count: u32::from_be_bytes([buffer[12], buffer[13], buffer[14], buffer[15]]),
            octet_count: u32::from_be_bytes([buffer[16], buffer[17], buffer[18], buffer[19]]),
        })
    }
}

/// Bloque de reporte (usado en SR y RR)
#[derive(Debug, Clone, PartialEq)]
pub struct ReportBlock {
    pub ssrc: u32,            // SSRC de la fuente
    pub fraction_lost: u8,    // Fracción de paquetes perdidos
    pub cumulative_lost: u32, // Número acumulado de paquetes perdidos (24 bits)
    pub highest_seq: u32,     // Número de secuencia más alto recibido
    pub jitter: u32,          // Jitter estimado
    pub lsr: u32,             // Último SR timestamp
    pub dlsr: u32,            // Delay desde el último SR
}

impl ReportBlock {
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();
        buffer.extend_from_slice(&self.ssrc.to_be_bytes());
        buffer.push(self.fraction_lost);
        // cumulative_lost es de 24 bits
        let lost_bytes = self.cumulative_lost.to_be_bytes();
        buffer.extend_from_slice(&lost_bytes[1..4]);
        buffer.extend_from_slice(&self.highest_seq.to_be_bytes());
        buffer.extend_from_slice(&self.jitter.to_be_bytes());
        buffer.extend_from_slice(&self.lsr.to_be_bytes());
        buffer.extend_from_slice(&self.dlsr.to_be_bytes());
        buffer
    }

    pub fn desde_bytes(buffer: &[u8]) -> Result<Self, RtcpError> {
        if buffer.len() < 24 {
            return Err(RtcpError::BufferCorto);
        }

        let ssrc = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]);
        let fraction_lost = buffer[4];
        let cumulative_lost = u32::from_be_bytes([0, buffer[5], buffer[6], buffer[7]]);
        let highest_seq = u32::from_be_bytes([buffer[8], buffer[9], buffer[10], buffer[11]]);
        let jitter = u32::from_be_bytes([buffer[12], buffer[13], buffer[14], buffer[15]]);
        let lsr = u32::from_be_bytes([buffer[16], buffer[17], buffer[18], buffer[19]]);
        let dlsr = u32::from_be_bytes([buffer[20], buffer[21], buffer[22], buffer[23]]);

        Ok(ReportBlock {
            ssrc,
            fraction_lost,
            cumulative_lost,
            highest_seq,
            jitter,
            lsr,
            dlsr,
        })
    }
}

/// Representa un paquete RTCP
#[derive(Debug)]
pub struct Rtcp {
    pub version: u8,
    pub padding: bool,
    pub count: u8,        // Número de bloques de reporte o SSRC (según tipo)
    pub tipo_paquete: u8, // 200, 201, 203, 206
    pub length: u16,
    pub ssrc_emisor: u32,

    // Campos específicos según tipo de paquete
    pub sender_info: Option<SenderInfo>, // Solo para SR
    pub report_blocks: Vec<ReportBlock>, // Para SR y RR
    pub razon: Option<String>,           // Solo para BYE
    pub ssrc_media: Option<u32>,         // Solo para PLI
}

impl Rtcp {
    /// Crea un nuevo paquete Sender Report (PT=200)
    pub fn nuevo_sr(
        ssrc_emisor: u32,
        sender_info: SenderInfo,
        report_blocks: Vec<ReportBlock>,
    ) -> Self {
        let count = report_blocks.len() as u8;
        // Header (4) + SSRC (4) + Sender Info (20) + Report Blocks (24 * count)
        let total_bytes = 4 + 4 + 20 + (24 * report_blocks.len());
        let length = (total_bytes / 4 - 1) as u16;

        Rtcp {
            version: 2,
            padding: false,
            count,
            tipo_paquete: 200,
            length,
            ssrc_emisor,
            sender_info: Some(sender_info),
            report_blocks,
            razon: None,
            ssrc_media: None,
        }
    }

    /// Crea un nuevo paquete Receiver Report (PT=201)
    pub fn nuevo_rr(ssrc_emisor: u32, report_blocks: Vec<ReportBlock>) -> Self {
        let count = report_blocks.len() as u8;
        // Header (4) + SSRC (4) + Report Blocks (24 * count)
        let total_bytes = 4 + 4 + (24 * report_blocks.len());
        let length = (total_bytes / 4 - 1) as u16;

        Rtcp {
            version: 2,
            padding: false,
            count,
            tipo_paquete: 201,
            length,
            ssrc_emisor,
            sender_info: None,
            report_blocks,
            razon: None,
            ssrc_media: None,
        }
    }

    /// Crea un nuevo paquete BYE (PT=203)
    pub fn nuevo_bye(ssrc_emisor: u32, razon_msg: Option<String>) -> Self {
        let mut total_bytes: u16 = 8;
        let razon_msg_bytes: Vec<u8> = razon_msg
            .as_ref()
            .map_or(Vec::new(), |s| s.as_bytes().to_vec());
        let razon_len = razon_msg_bytes.len() as u16;

        if razon_len > 0 {
            let payload_len = 1 + razon_len;
            let payload_con_padding = payload_len.div_ceil(4);
            total_bytes += payload_con_padding;
        }

        let length_palabras = total_bytes / 4;

        Rtcp {
            version: 2,
            padding: false,
            count: 1,
            tipo_paquete: 203,
            length: length_palabras - 1,
            ssrc_emisor,
            sender_info: None,
            report_blocks: Vec::new(),
            razon: razon_msg,
            ssrc_media: None,
        }
    }

    /// Crea un nuevo paquete PLI (PT=206)
    pub fn nuevo_pli(ssrc_emisor: u32, ssrc_media: u32) -> Self {
        Rtcp {
            version: 2,
            padding: false,
            count: 1,
            tipo_paquete: 206,
            length: 2,
            ssrc_emisor,
            sender_info: None,
            report_blocks: Vec::new(),
            razon: None,
            ssrc_media: Some(ssrc_media),
        }
    }

    /// Serializa el header común RTCP
    fn serializar_header(&self, buffer: &mut Vec<u8>) {
        let byte0: u8 = (self.version << 6) | ((self.padding as u8) << 5) | (self.count & 0x1F);
        buffer.push(byte0);
        buffer.push(self.tipo_paquete);
        buffer.push(((self.length >> 8) & 0xFF) as u8);
        buffer.push((self.length & 0xFF) as u8);
        buffer.extend_from_slice(&self.ssrc_emisor.to_be_bytes());
    }

    /// Serializa el payload de un Sender Report
    fn serializar_sr(&self, buffer: &mut Vec<u8>) {
        if let Some(si) = &self.sender_info {
            buffer.extend_from_slice(&si.a_bytes());
        }
        self.serializar_report_blocks(buffer);
    }

    /// Serializa los bloques de reporte
    fn serializar_report_blocks(&self, buffer: &mut Vec<u8>) {
        for rb in &self.report_blocks {
            buffer.extend_from_slice(&rb.a_bytes());
        }
    }

    /// Serializa el payload de un BYE
    fn serializar_bye(&self, buffer: &mut Vec<u8>) {
        if let Some(razon) = &self.razon {
            let bytes_razon = razon.as_bytes();
            buffer.push(bytes_razon.len() as u8);
            buffer.extend_from_slice(bytes_razon);

            // Padding to 32-bit boundary
            while buffer.len() % 4 != 0 {
                buffer.push(0);
            }
        }
    }

    /// Serializa el payload de un PLI
    fn serializar_pli(&self, buffer: &mut Vec<u8>) {
        if let Some(ssrc_media) = self.ssrc_media {
            buffer.extend_from_slice(&ssrc_media.to_be_bytes());
        }
    }

    /// Serializa el paquete en un buffer de bytes
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();
        self.serializar_header(&mut buffer);

        match self.tipo_paquete {
            200 => self.serializar_sr(&mut buffer),
            201 => self.serializar_report_blocks(&mut buffer),
            203 => self.serializar_bye(&mut buffer),
            206 => self.serializar_pli(&mut buffer),
            _ => {}
        }

        buffer
    }

    /// Parsea el header común RTCP
    fn parsear_header(buffer: &[u8]) -> Result<(u8, bool, u8, u8, u16, u32), RtcpError> {
        if buffer.len() < 8 {
            return Err(RtcpError::BufferCorto);
        }

        let version = (buffer[0] >> 6) & 0x03;
        let padding = ((buffer[0] >> 5) & 0x01) == 1;
        let count = buffer[0] & 0x1F;
        let tipo_paquete = buffer[1];
        let length = u16::from_be_bytes([buffer[2], buffer[3]]);
        let ssrc_emisor = u32::from_be_bytes([buffer[4], buffer[5], buffer[6], buffer[7]]);

        Ok((version, padding, count, tipo_paquete, length, ssrc_emisor))
    }

    /// Parsea un Sender Report (PT=200)
    fn parsear_sr(buffer: &[u8], count: u8) -> Result<(Option<SenderInfo>, Vec<ReportBlock>), RtcpError> {
        if buffer.len() < 28 {
            return Err(RtcpError::BufferCorto);
        }

        let sender_info = Some(SenderInfo::desde_bytes(&buffer[8..])?);
        let report_blocks = Self::parsear_report_blocks(&buffer[28..], count)?;

        Ok((sender_info, report_blocks))
    }

    /// Parsea los bloques de reporte desde un offset dado
    fn parsear_report_blocks(buffer: &[u8], count: u8) -> Result<Vec<ReportBlock>, RtcpError> {
        let mut report_blocks = Vec::new();
        let mut offset = 0;

        for _ in 0..count {
            if offset + 24 > buffer.len() {
                break;
            }
            report_blocks.push(ReportBlock::desde_bytes(&buffer[offset..])?);
            offset += 24;
        }

        Ok(report_blocks)
    }

    /// Parsea un paquete BYE (PT=203)
    fn parsear_bye(buffer: &[u8]) -> Option<String> {
        if buffer.len() <= 8 {
            return None;
        }

        let razon_len = buffer[8] as usize;
        if 9 + razon_len <= buffer.len() {
            let razon_bytes = &buffer[9..9 + razon_len];
            Some(String::from_utf8_lossy(razon_bytes).into_owned())
        } else {
            None
        }
    }

    /// Parsea un paquete PLI (PT=206)
    fn parsear_pli(buffer: &[u8], count: u8) -> Option<u32> {
        if count == 1 && buffer.len() >= 12 {
            Some(u32::from_be_bytes([buffer[8], buffer[9], buffer[10], buffer[11]]))
        } else {
            None
        }
    }

    /// Deserializa un paquete RTCP desde un buffer de bytes
    pub fn desde_bytes(buffer: &[u8]) -> Result<Self, RtcpError> {
        let (version, padding, count, tipo_paquete, length, ssrc_emisor) =
            Self::parsear_header(buffer)?;

        let mut sender_info: Option<SenderInfo> = None;
        let mut report_blocks: Vec<ReportBlock> = Vec::new();
        let mut razon: Option<String> = None;
        let mut ssrc_media: Option<u32> = None;

        match tipo_paquete {
            200 => {
                let (si, rb) = Self::parsear_sr(buffer, count)?;
                sender_info = si;
                report_blocks = rb;
            }
            201 => {
                report_blocks = Self::parsear_report_blocks(&buffer[8..], count)?;
            }
            203 => {
                razon = Self::parsear_bye(buffer);
            }
            206 => {
                ssrc_media = Self::parsear_pli(buffer, count);
            }
            _ => {
                return Err(RtcpError::TipoIncorrecto);
            }
        }

        Ok(Rtcp {
            version,
            padding,
            count,
            tipo_paquete,
            length,
            ssrc_emisor,
            sender_info,
            report_blocks,
            razon,
            ssrc_media,
        })
    }

    /// Verifica si es un paquete SR
    pub fn es_sr(&self) -> bool {
        self.tipo_paquete == 200
    }

    /// Verifica si es un paquete RR
    pub fn es_rr(&self) -> bool {
        self.tipo_paquete == 201
    }

    /// Verifica si es un paquete BYE
    pub fn es_bye(&self) -> bool {
        self.tipo_paquete == 203
    }

    /// Verifica si es un paquete PLI
    pub fn es_pli(&self) -> bool {
        self.tipo_paquete == 206 && self.count == 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========== Tests SR ==========

    #[test]
    fn test_rtcp_nuevo_sr_sin_reports() {
        let sender_info = SenderInfo {
            ntp_timestamp: 0x123456789ABCDEF0,
            rtp_timestamp: 0x11223344,
            packet_count: 100,
            octet_count: 50000,
        };

        let rtcp = Rtcp::nuevo_sr(0xDEADBEEF, sender_info, vec![]);

        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.tipo_paquete, 200);
        assert_eq!(rtcp.count, 0);
        assert_eq!(rtcp.length, 6); // (28 bytes / 4) - 1
        assert!(rtcp.es_sr());
        assert!(!rtcp.es_rr());
    }

    #[test]
    fn test_rtcp_nuevo_sr_con_reports() {
        let sender_info = SenderInfo {
            ntp_timestamp: 0x123456789ABCDEF0,
            rtp_timestamp: 0x11223344,
            packet_count: 100,
            octet_count: 50000,
        };

        let report_block = ReportBlock {
            ssrc: 0x11111111,
            fraction_lost: 10,
            cumulative_lost: 50,
            highest_seq: 1000,
            jitter: 20,
            lsr: 0x22222222,
            dlsr: 0x33333333,
        };

        let rtcp = Rtcp::nuevo_sr(0xDEADBEEF, sender_info, vec![report_block]);

        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.report_blocks.len(), 1);
        assert_eq!(rtcp.length, 12); // (52 bytes / 4) - 1
    }

    #[test]
    fn test_sr_serialization_deserialization() {
        let sender_info = SenderInfo {
            ntp_timestamp: 0xAABBCCDDEEFF0011,
            rtp_timestamp: 0x12345678,
            packet_count: 200,
            octet_count: 100000,
        };

        let rtcp_original = Rtcp::nuevo_sr(0xCAFEBABE, sender_info, vec![]);
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado =
            Rtcp::desde_bytes(&bytes).expect("Deserialización debe ser exitosa");

        assert_eq!(rtcp_original.tipo_paquete, rtcp_deserializado.tipo_paquete);
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert!(rtcp_deserializado.sender_info.is_some());
    }

    // ========== Tests RR ==========

    #[test]
    fn test_rtcp_nuevo_rr_sin_reports() {
        let rtcp = Rtcp::nuevo_rr(0x12345678, vec![]);

        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.tipo_paquete, 201);
        assert_eq!(rtcp.count, 0);
        assert_eq!(rtcp.length, 1); // (8 bytes / 4) - 1
        assert!(rtcp.es_rr());
        assert!(!rtcp.es_sr());
    }

    #[test]
    fn test_rtcp_nuevo_rr_con_reports() {
        let report_block = ReportBlock {
            ssrc: 0xAAAAAAAA,
            fraction_lost: 5,
            cumulative_lost: 25,
            highest_seq: 2000,
            jitter: 15,
            lsr: 0x44444444,
            dlsr: 0x55555555,
        };

        let rtcp = Rtcp::nuevo_rr(0x87654321, vec![report_block]);

        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.report_blocks.len(), 1);
        assert_eq!(rtcp.length, 7); // (32 bytes / 4) - 1
        assert!(rtcp.sender_info.is_none());
    }

    #[test]
    fn test_rr_serialization_deserialization() {
        let report_block = ReportBlock {
            ssrc: 0xBBBBBBBB,
            fraction_lost: 15,
            cumulative_lost: 75,
            highest_seq: 3000,
            jitter: 30,
            lsr: 0x66666666,
            dlsr: 0x77777777,
        };

        let rtcp_original = Rtcp::nuevo_rr(0xDEADBEEF, vec![report_block]);
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado =
            Rtcp::desde_bytes(&bytes).expect("Deserialización debe ser exitosa");

        assert_eq!(rtcp_original.tipo_paquete, rtcp_deserializado.tipo_paquete);
        assert_eq!(rtcp_original.count, rtcp_deserializado.count);
        assert_eq!(
            rtcp_original.report_blocks.len(),
            rtcp_deserializado.report_blocks.len()
        );
    }

    // ========== Tests BYE ==========

    #[test]
    fn test_rtcp_nuevo_bye_sin_razon() {
        let rtcp = Rtcp::nuevo_bye(0x12345678, None);

        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.length, 1);
        assert_eq!(rtcp.ssrc_emisor, 0x12345678);
        assert_eq!(rtcp.razon, None);
        assert!(rtcp.es_bye());
        assert!(!rtcp.es_pli());
    }

    #[test]
    fn test_rtcp_nuevo_bye_con_razon() {
        let razon = Some("Call ended".to_string());
        let rtcp = Rtcp::nuevo_bye(0xABCDEF01, razon.clone());

        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.razon, razon);
        assert!(rtcp.es_bye());
    }

    // ========== Tests PLI ==========

    #[test]
    fn test_rtcp_nuevo_pli() {
        let rtcp = Rtcp::nuevo_pli(0x11111111, 0x22222222);

        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.padding, false);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 206);
        assert_eq!(rtcp.length, 2);
        assert_eq!(rtcp.ssrc_emisor, 0x11111111);
        assert_eq!(rtcp.ssrc_media, Some(0x22222222));
        assert!(rtcp.es_pli());
        assert!(!rtcp.es_bye());
    }

    #[test]
    fn test_pli_round_trip() {
        let rtcp_original = Rtcp::nuevo_pli(0xAAAAAAAA, 0xBBBBBBBB);
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes).expect("Round trip debe ser exitoso");

        assert_eq!(rtcp_original.version, rtcp_deserializado.version);
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.ssrc_media, rtcp_deserializado.ssrc_media);
    }

    #[test]
    fn test_bye_round_trip() {
        let rtcp_original = Rtcp::nuevo_bye(0xDEADBEEF, Some("Test".to_string()));
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado =
            Rtcp::desde_bytes(&bytes).expect("Round trip BYE debe ser exitoso");

        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.razon, rtcp_deserializado.razon);
        assert!(rtcp_deserializado.es_bye());
    }
}
