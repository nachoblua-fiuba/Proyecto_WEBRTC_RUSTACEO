use std::sync::mpsc::Sender;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Errores paquetes RTCP
#[derive(Debug, Clone, PartialEq)]
pub enum RtcpError {
    BufferCorto,
    TipoIncorrecto,
}

// ========== STATS ==========

/// Snapshot de estadisticas para monitoring/logging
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
    pub fraction_lost: f32,          // As percentage
    pub jitter_ms: f32,              // Jitter in milliseconds
    pub highest_seq_received: u32,
    
    // RTT calculation (from RR feedback about our stream)
    pub rtt_ms: Option<f32>,
    
    // Stats about remote's transmission (from their SR)
    pub remote_packets_sent: Option<u32>,
    pub remote_octets_sent: Option<u32>,
}

impl std::fmt::Display for RtcpStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, 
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
            self.rtt_ms.map(|rtt| format!("{:.2}ms", rtt)).unwrap_or_else(|| "N/A".to_string())
        )
    }
}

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

/// Tracks receiver statistics for RR generation
#[derive(Debug, Clone)]
pub struct ReceiverStats {
    pub ssrc: u32,                          // SSRC of the source we're receiving from
    pub base_seq: Option<u32>,              // First sequence number received
    pub highest_seq: u32,                   // Highest sequence number received
    pub packets_received: u32,
    pub packets_expected_prior: u32,        // For interval loss calculation
    pub packets_received_prior: u32,        // For interval loss calculation
    pub jitter: f64,                        // Interarrival jitter (in timestamp units)
    pub last_sr_ntp: u32,                   // Middle 32 bits of NTP from last SR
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
        self.base_seq.map(|base| {
            self.highest_seq.saturating_sub(base).saturating_add(1)
        }).unwrap_or(0)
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
        let dlsr = self.last_sr_received.map(|t| {
            let elapsed = t.elapsed().as_secs_f64();
            (elapsed * 65536.0) as u32
        }).unwrap_or(0);
        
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
            
            println!("[RTCP] Received SR from {:08X}: {} packets, {} octets",
                sr.ssrc_emisor, sender_info.packet_count, sender_info.octet_count);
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
                
                println!("[RTCP] Received RR about our stream: lost={} ({:.1}%), jitter={}",
                    rb.cumulative_lost,
                    (rb.fraction_lost as f32 / 256.0) * 100.0,
                    rb.jitter);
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
        match self {
            RtcpError::BufferCorto => write!(f, "Buffer demasiado corto para ser un paquete RTCP válido"),
            RtcpError::TipoIncorrecto => write!(f, "Tipo de paquete RTCP no soportado"),
        }
    }
}

impl std::error::Error for RtcpError {}

/// Tipos de paquetes RTCP soportados
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RtcpPacketType {
    Sr = 200,       // Sender Report
    Rr = 201,       // Receiver Report
    Bye = 203,      // BYE
    Psfb = 206,     // Payload-Specific Feedback (usado para PLI)
}

/// Información del emisor (Sender Info) en SR
#[derive(Debug, Clone, PartialEq)]
pub struct SenderInfo {
    pub ntp_timestamp: u64,      // Timestamp NTP (32 bits segundos + 32 bits fracción)
    pub rtp_timestamp: u32,      // Timestamp RTP
    pub packet_count: u32,       // Número de paquetes enviados
    pub octet_count: u32,        // Número de octetos enviados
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
                buffer[0], buffer[1], buffer[2], buffer[3],
                buffer[4], buffer[5], buffer[6], buffer[7],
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
    pub ssrc: u32,               // SSRC de la fuente
    pub fraction_lost: u8,       // Fracción de paquetes perdidos
    pub cumulative_lost: u32,    // Número acumulado de paquetes perdidos (24 bits)
    pub highest_seq: u32,        // Número de secuencia más alto recibido
    pub jitter: u32,             // Jitter estimado
    pub lsr: u32,                // Último SR timestamp
    pub dlsr: u32,               // Delay desde el último SR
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
    pub sender_info: Option<SenderInfo>,      // Solo para SR
    pub report_blocks: Vec<ReportBlock>,      // Para SR y RR
    pub razon: Option<String>,                // Solo para BYE
    pub ssrc_media: Option<u32>,              // Solo para PLI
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
        let razon_msg_bytes: Vec<u8> = razon_msg.as_ref().map_or(Vec::new(), |s| s.as_bytes().to_vec());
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

    /// Serializa el paquete en un buffer de bytes
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();

        // Header común
        let byte0: u8 = (self.version << 6) | ((self.padding as u8) << 5) | (self.count & 0x1F);
        buffer.push(byte0);
        buffer.push(self.tipo_paquete);
        buffer.push(((self.length >> 8) & 0xFF) as u8);
        buffer.push((self.length & 0xFF) as u8);
        buffer.extend_from_slice(&self.ssrc_emisor.to_be_bytes());

        match self.tipo_paquete {
            200 => {
                // Sender Report
                if let Some(si) = &self.sender_info {
                    buffer.extend_from_slice(&si.a_bytes());
                }
                for rb in &self.report_blocks {
                    buffer.extend_from_slice(&rb.a_bytes());
                }
            }
            201 => {
                // Receiver Report
                for rb in &self.report_blocks {
                    buffer.extend_from_slice(&rb.a_bytes());
                }
            }
            203 => {
                // BYE
                if let Some(razon) = &self.razon {
                    let bytes_razon = razon.as_bytes();
                    buffer.push(bytes_razon.len() as u8); 
                    buffer.extend_from_slice(bytes_razon);
                    
                    while buffer.len() % 4 != 0 {
                        buffer.push(0);
                    }
                }
            }
            206 => {
                // PLI
                if let Some(ssrc_media) = self.ssrc_media {
                    buffer.extend_from_slice(&ssrc_media.to_be_bytes());
                }
            }
            _ => {}
        }
        
        buffer
    }

    /// Deserializa un paquete RTCP desde un buffer de bytes
    pub fn desde_bytes(buffer: &[u8]) -> Result<Self, RtcpError> {
        if buffer.len() < 8 {
            return Err(RtcpError::BufferCorto);
        }

        let version = (buffer[0] >> 6) & 0x03;
        let padding = ((buffer[0] >> 5) & 0x01) == 1;
        let count = buffer[0] & 0x1F;
        let tipo_paquete = buffer[1];
        let length = u16::from_be_bytes([buffer[2], buffer[3]]);
        let ssrc_emisor = u32::from_be_bytes([buffer[4], buffer[5], buffer[6], buffer[7]]);

        let mut sender_info: Option<SenderInfo> = None;
        let mut report_blocks: Vec<ReportBlock> = Vec::new();
        let mut razon: Option<String> = None;
        let mut ssrc_media: Option<u32> = None;

        match tipo_paquete {
            200 => {
                // Sender Report
                if buffer.len() < 28 {
                    return Err(RtcpError::BufferCorto);
                }
                sender_info = Some(SenderInfo::desde_bytes(&buffer[8..])?);
                
                let mut offset = 28;
                for _ in 0..count {
                    if offset + 24 > buffer.len() {
                        break;
                    }
                    report_blocks.push(ReportBlock::desde_bytes(&buffer[offset..])?);
                    offset += 24;
                }
            }
            201 => {
                // Receiver Report
                let mut offset = 8;
                for _ in 0..count {
                    if offset + 24 > buffer.len() {
                        break;
                    }
                    report_blocks.push(ReportBlock::desde_bytes(&buffer[offset..])?);
                    offset += 24;
                }
            }
            203 => {
                // BYE
                let mut offset = 8;
                if offset < buffer.len() {
                    let razon_len_byte = buffer[offset] as usize;
                    offset += 1;
                    if offset + razon_len_byte <= buffer.len() {
                        let razon_bytes = &buffer[offset..offset + razon_len_byte];
                        razon = Some(String::from_utf8_lossy(razon_bytes).into_owned());
                    }
                }
            }
            206 => {
                // PLI
                if count == 1 && buffer.len() >= 12 {
                    ssrc_media = Some(u32::from_be_bytes([
                        buffer[8], buffer[9], buffer[10], buffer[11]
                    ]));
                }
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
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Deserialización debe ser exitosa");
        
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
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Deserialización debe ser exitosa");
        
        assert_eq!(rtcp_original.tipo_paquete, rtcp_deserializado.tipo_paquete);
        assert_eq!(rtcp_original.count, rtcp_deserializado.count);
        assert_eq!(rtcp_original.report_blocks.len(), rtcp_deserializado.report_blocks.len());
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
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Round trip debe ser exitoso");
        
        assert_eq!(rtcp_original.version, rtcp_deserializado.version);
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.ssrc_media, rtcp_deserializado.ssrc_media);
    }

    #[test]
    fn test_bye_round_trip() {
        let rtcp_original = Rtcp::nuevo_bye(0xDEADBEEF, Some("Test".to_string()));
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Round trip BYE debe ser exitoso");
        
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.razon, rtcp_deserializado.razon);
        assert!(rtcp_deserializado.es_bye());
    }
}