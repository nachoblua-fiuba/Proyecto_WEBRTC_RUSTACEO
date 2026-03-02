use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use super::frame_encoding::EncodedFrame;
use crate::config::utils::{load_u16_or_default, load_usize_or_default};
use crate::logging::logger::Logger;
use crate::rtp_tools;

/// configuracion para el RTP frame assembler
#[derive(Clone)]
pub struct FrameAssemblerConfig {
    pub max_wait_time: Duration,
    pub max_frames_buffered: usize,
    pub max_seq_gap: u16,
}

impl Default for FrameAssemblerConfig {
    fn default() -> Self {
        let max_wait_ms = load_usize_or_default("media", "frame_max_wait_ms", 100) as u64;
        let max_frames = load_usize_or_default("media", "max_frames_buffered", 5);
        let max_gap = load_u16_or_default("media", "max_seq_gap", 100);

        Self {
            max_wait_time: Duration::from_millis(max_wait_ms),
            max_frames_buffered: max_frames,
            max_seq_gap: max_gap,
        }
    }
}

/// paquete RTP individual con metadata
#[derive(Clone)]
struct RtpPacketInfo {
    sequence_number: u16,
    timestamp: u32,
    marker: bool,
    payload: Vec<u8>,
}

/// un frame en proceso de ensamblado
struct FrameInProgress {
    timestamp: u32,
    packets: BTreeMap<u16, RtpPacketInfo>,
    first_seq: u16,
    last_seq: Option<u16>,
    started_at: Instant,
    /// true si recibimos un paquete FU-A con Start bit = 1
    has_fu_start: bool,
    /// true si el frame contiene paquetes FU-A
    has_fu_packets: bool,
}

impl FrameInProgress {
    fn new(timestamp: u32, first_seq: u16) -> Self {
        Self {
            timestamp,
            packets: BTreeMap::new(),
            first_seq,
            last_seq: None,
            started_at: Instant::now(),
            has_fu_start: false,
            has_fu_packets: false,
        }
    }

    fn is_complete(&self) -> bool {
        if let Some(last_seq) = self.last_seq {
            // verificar si tenemos todos los paquetes desde first_seq hasta last_seq
            let expected_count = seq_diff(self.first_seq, last_seq) + 1;
            if self.packets.len() != expected_count as usize {
                return false;
            }
            // si el frame tiene paquetes FU-A, debe tener el paquete con Start bit
            if self.has_fu_packets && !self.has_fu_start {
                return false;
            }
            true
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
            if let Some(p) = prev_seq
                && seq_diff(p, seq) > max_gap
            {
                return true;
            }
            prev_seq = Some(seq);
        }
        false
    }
}

/// estructura del ensamblador de frames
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
    /// crea un nuevo ensamblador con la configuracion especificada
    pub fn new(config: FrameAssemblerConfig) -> Self {
        Self {
            config,
            frames: VecDeque::new(),
            last_processed_seq: None,
            stats: AssemblerStats::default(),
        }
    }

    /// crea un nuevo ensamblador con configuracion por defecto
    pub fn with_defaults() -> Self {
        Self::new(FrameAssemblerConfig::default())
    }

    /// agregar un paquete RTP al ensamblador
    /// Some(EncodedFrame) si se completo un frame
    pub fn add_packet(&mut self, rtp_packet: &[u8]) -> Option<(EncodedFrame, u32)> {
        self.stats.packets_received += 1;

        let rtp_info = rtp_tools::h264rtp_packetizer::parse_rtp_packet(rtp_packet)?;

        let packet_info = RtpPacketInfo {
            sequence_number: rtp_info.sequence_number,
            timestamp: rtp_info.timestamp,
            marker: rtp_info.marker,
            payload: rtp_info.payload,
        };

        if self.is_packet_too_late(&packet_info) {
            self.stats.packets_too_late += 1;
            let logger = Logger::new("ASSEMBLER", "media_call.log");
            logger.info(&format!(
                "paquete seq={} llego muy tarde, descartando",
                packet_info.sequence_number
            ));
            return None;
        }

        if let Some(last_seq) = self.last_processed_seq
            && is_seq_before(packet_info.sequence_number, last_seq)
        {
            self.stats.packets_reordered += 1;
        }

        // encontrar o crear el frame para este timestamp
        let frame_idx =
            self.find_or_create_frame(packet_info.timestamp, packet_info.sequence_number);

        // agregar paquete al frame
        let frame = &mut self.frames[frame_idx];
        frame
            .packets
            .insert(packet_info.sequence_number, packet_info.clone());

        // actualizar first_seq si este paquete tiene un numero de secuencia menor
        if is_seq_before(packet_info.sequence_number, frame.first_seq) {
            frame.first_seq = packet_info.sequence_number;
        }

        // verificar si es un paquete FU-A y trackear el Start bit
        Self::is_packet_fua_and_track(&packet_info, frame);

        // actualizar last_seq si este es un paquete con bit marker
        if packet_info.marker {
            frame.last_seq = Some(packet_info.sequence_number);
        }

        self.last_processed_seq = Some(packet_info.sequence_number);

        // limpiar frames viejos
        self.cleanup_old_frames();

        // verificar si hay frames listos
        self.try_extract_completed_frame()
    }

    fn is_packet_fua_and_track(packet: &RtpPacketInfo, frame: &mut FrameInProgress) {
        if !packet.payload.is_empty() {
            let nal_type = packet.payload[0] & 0x1F;
            if nal_type == 28 && packet.payload.len() >= 2 {
                frame.has_fu_packets = true;
                let fu_header = packet.payload[1];
                if (fu_header & 0x80) != 0 {
                    frame.has_fu_start = true;
                }
            }
        }
    }

    /// verificar si un paquete llego demasiado tarde como para ser util
    fn is_packet_too_late(&self, packet: &RtpPacketInfo) -> bool {
        // si ya tenemos un frame completo con un timestamp posterior, este paquete llego tarde
        for frame in &self.frames {
            if frame.timestamp < packet.timestamp && frame.is_complete() {
                return true;
            }
        }
        false
    }

    /// encontrar frame existente o crear uno nuevo
    fn find_or_create_frame(&mut self, timestamp: u32, seq: u16) -> usize {
        // intentar encontrar frame existente con este timestamp
        for (idx, frame) in self.frames.iter().enumerate() {
            if frame.timestamp == timestamp {
                return idx;
            }
        }

        // crear nuevo frame
        if self.frames.len() >= self.config.max_frames_buffered {
            // remover el frame incompleto mas viejo
            if let Some(pos) = self.frames.iter().position(|f| !f.is_complete()) {
                let logger = Logger::new("ASSEMBLER", "media_call.log");
                logger.info(&format!(
                    "buffer lleno, removiendo frame incompleto en timestamp {}",
                    self.frames[pos].timestamp
                ));
                self.frames.remove(pos);
                self.stats.frames_discarded_gaps += 1;
            }
        }

        self.frames.push_back(FrameInProgress::new(timestamp, seq));
        self.frames.len() - 1
    }

    /// limpiar frames expirados o problematicos
    fn cleanup_old_frames(&mut self) {
        let logger = Logger::new("ASSEMBLER", "media_call.log");
        self.frames.retain(|frame| {
            if frame.is_expired(self.config.max_wait_time) {
                logger.info(&format!(
                    "frame timeout (ts={}, espera {:?})",
                    frame.timestamp,
                    frame.started_at.elapsed()
                ));
                self.stats.frames_discarded_timeout += 1;
                return false;
            }

            if frame.has_significant_gaps(self.config.max_seq_gap) {
                logger.info(&format!(
                    "frame tiene gaps significativos (ts={}), descartando",
                    frame.timestamp
                ));
                self.stats.frames_discarded_gaps += 1;
                return false;
            }

            true
        });
    }

    /// intentar extraer un frame completado
    fn try_extract_completed_frame(&mut self) -> Option<(EncodedFrame, u32)> {
        // buscar el frame completo con el timestamp mas bajo
        let complete_idx = self
            .frames
            .iter()
            .enumerate()
            .filter(|(_, f)| f.is_complete())
            .min_by_key(|(_, f)| f.timestamp)
            .map(|(idx, _)| idx)?;

        let frame = self.frames.remove(complete_idx)?;
        let completed_ts = frame.timestamp;
        self.stats.frames_completed += 1;

        // descartar todos los frames con timestamp menor (ya son obsoletos)
        let logger = Logger::new("ASSEMBLER", "media_call.log");
        let frames_before = self.frames.len();
        self.frames
            .retain(|f| !is_timestamp_before(f.timestamp, completed_ts));
        let discarded = frames_before - self.frames.len();
        if discarded > 0 {
            logger.info(&format!(
                "descartados {} frames obsoletos (ts < {})",
                discarded, completed_ts
            ));
            self.stats.frames_discarded_gaps += discarded as u64;
        }

        logger.info(&format!(
            "frame completo ensamblado (ts={}, {} paquetes, {:?} latencia)",
            frame.timestamp,
            frame.packets.len(),
            frame.started_at.elapsed()
        ));

        Some((self.assemble_frame(frame), completed_ts))
    }

    /// ensamblar el frame final a partir de los paquetes
    fn assemble_frame(&self, frame: FrameInProgress) -> EncodedFrame {
        let mut frame_nals: Vec<Vec<u8>> = Vec::new();
        let mut fu_buffer: Vec<u8> = Vec::new();

        // procesar paquetes en orden de secuencia
        for (_seq, packet) in frame.packets {
            let nal_type = packet.payload[0] & 0x1F;

            match nal_type {
                1..=23 => {
                    // unidad NAL individual
                    frame_nals.push(packet.payload);
                }
                24 => {
                    // STAP-A (agregacion)
                    let nals =
                        rtp_tools::h264rtp_packetizer::depacketize_rtp_payload(&packet.payload);
                    frame_nals.extend(nals);
                }
                28 => {
                    // FU-A (fragmentacion)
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
                    let logger = Logger::new("ASSEMBLER", "media_call.log");
                    logger.error(&format!("tipo NAL desconocido: {}", nal_type));
                }
            }
        }

        // combinar todos los NALs con start codes
        let mut frame_data = Vec::new();
        for nal in &frame_nals {
            frame_data.extend_from_slice(&[0x00, 0x00, 0x01]);
            frame_data.extend_from_slice(nal);
        }

        let default_width = load_usize_or_default("media", "default_video_width", 1920);
        let default_height = load_usize_or_default("media", "default_video_height", 1080);

        EncodedFrame {
            data: frame_data,
            dimensions: (default_width, default_height),
        }
    }

    /// retorna las estadisticas actuales del ensamblador
    pub fn get_stats(&self) -> &AssemblerStats {
        &self.stats
    }

    /// reinicia las estadisticas del ensamblador
    pub fn reset_stats(&mut self) {
        self.stats = AssemblerStats::default();
    }
}

// funciones auxiliares para aritmetica de numeros de secuencia
fn seq_diff(seq1: u16, seq2: u16) -> u16 {
    seq2.wrapping_sub(seq1)
}

fn is_seq_before(seq1: u16, seq2: u16) -> bool {
    let diff = seq_diff(seq1, seq2);
    diff > 0 && diff < 32768
}

/// compara timestamps RTP con manejo de wraparound (32 bits)
fn is_timestamp_before(ts1: u32, ts2: u32) -> bool {
    let diff = ts2.wrapping_sub(ts1);
    diff > 0 && diff < 0x80000000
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
