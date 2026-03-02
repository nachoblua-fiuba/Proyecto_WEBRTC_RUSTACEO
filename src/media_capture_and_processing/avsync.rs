//! Audio/Video Synchronization usando RTCP SR NTP↔RTP mapping
//!
//! Este modulo implementa lip-sync basado en Sender Reports.
//! Convierte timestamps RTP de diferentes tasas de reloj (90kHz para video,
//! 48kHz para audio) a una referencia de tiempo NTP común para la sync.

use crate::config::utils::{load_f64_or_default, load_int_or_default};
use crate::logging::logger::Logger;
use std::sync::{Arc, RwLock};
use std::time::Instant;

/// Clock rates para RTP streams
pub const VIDEO_CLOCK_RATE: u32 = 90_000; // 90kHz para H.264 video
pub const AUDIO_CLOCK_RATE: u32 = 48_000; // 48kHz para Opus audio

/// NTP↔RTP mapping a partir de un RTCP Sender Report
#[derive(Debug, Clone, Copy)]
pub struct SyncMapping {
    /// NTP timestamp a partir de SR (64-bit: seconds since 1900 + fraction)
    pub ntp_timestamp: u64,
    /// RTP timestamp a partir de SR
    pub rtp_timestamp: u32,
    /// Clock rate para este stream (90000 para video, 48000 para audio)
    pub clock_rate: u32,
    /// Cuando se recibio este mapping (hora local)
    pub received_at: Instant,
}

impl SyncMapping {
    /// crea un nuevo mapping de sincronizacion ntp/rtp
    pub fn new(ntp_timestamp: u64, rtp_timestamp: u32, clock_rate: u32) -> Self {
        Self {
            ntp_timestamp,
            rtp_timestamp,
            clock_rate,
            received_at: Instant::now(),
        }
    }

    /// Convierte un timestamp RTP a tiempo NTP usando este mapping
    /// Formula: NTP_packet = NTP_sr + (RTP_packet - RTP_sr) / clock_rate
    /// Returns NTP time como f64 en segundos (para una comparación mas facil)
    pub fn rtp_to_ntp_seconds(&self, rtp_timestamp: u32) -> f64 {
        // Manejar wraparound de RTP timestamp usando wrapping_sub
        let rtp_diff = rtp_timestamp.wrapping_sub(self.rtp_timestamp) as i32;
        let seconds_diff = rtp_diff as f64 / self.clock_rate as f64;

        // Convertir timestamp NTP a segundos
        let ntp_seconds = self.ntp_to_seconds();

        ntp_seconds + seconds_diff
    }

    /// Convertir 64-bit NTP timestamp a segundos (f64)
    fn ntp_to_seconds(&self) -> f64 {
        let seconds = (self.ntp_timestamp >> 32) as f64;
        let fraction = (self.ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
        seconds + fraction
    }

    /// Verifica si este mapping sigue siendo válido (no demasiado antiguo)
    pub fn is_valid(&self, max_age_secs: u64) -> bool {
        self.received_at.elapsed().as_secs() < max_age_secs
    }
}

/// Maneja el estado de sincronizacion A/V para una llamada
#[derive(Debug)]
pub struct AVSyncManager {
    /// Mapping para el stream de video remoto
    video_mapping: Option<SyncMapping>,
    /// Mapping para el stream de audio remoto
    audio_mapping: Option<SyncMapping>,
    /// Tenemos suficiente data para sync ya? (ambos mappings validos)
    sync_ready: bool,
    /// Tiempo maximo de los mappings antes de considerarlos obsoletos (segundos)
    max_mapping_age_secs: u64,
    /// Tiempo de inicio de reproduccion de audio (local)
    audio_start_time: Option<Instant>,
    /// Primer timestamp NTP de audio recibido
    first_audio_ntp: Option<f64>,
    /// Ultimo timestamp RTP de audio conocido que se esta reproduciendo
    _last_audio_rtp: Option<u32>,
    /// Cuando recibimos la ultima actualizacion de audio RTP (para tracking de playout)
    _last_audio_rtp_time: Option<Instant>,
    /// Modo debug - solo log, no afecta la reproduccion
    debug_only: bool,
    /// Correccion acumulada de drift (actualizada cuando recibimos un SR fresco)
    drift_correction_secs: f64,
    /// Ultima actualizacion de SR
    last_sr_time: Option<Instant>,
    /// Drift minimo en segundos para considerar como significativo (configurable)
    min_drift_secs: f64,
    /// Drift maximo en segundos antes de ignorar el SR (configurable)
    max_drift_secs: f64,
    /// Video puede estar adelantado hasta este valor en ms antes de esperar (configurable)
    max_ahead_ms: f64,
    /// Video puede estar atrasado hasta este valor en ms antes de dropear (configurable)
    max_behind_ms: f64,
}

impl AVSyncManager {
    /// crea un nuevo administrador de sincronizacion a/v
    pub fn new() -> Self {
        Self {
            video_mapping: None,
            audio_mapping: None,
            sync_ready: false,
            max_mapping_age_secs: load_int_or_default("avsync", "max_mapping_age_secs", 30),
            audio_start_time: None,
            first_audio_ntp: None,
            _last_audio_rtp: None,
            _last_audio_rtp_time: None,
            debug_only: false, // SYNC ACTIVADO - Toma decisiones, no solo log
            drift_correction_secs: 0.0,
            last_sr_time: None,
            min_drift_secs: load_f64_or_default("avsync", "min_drift_ms", 10.0) / 1000.0,
            max_drift_secs: load_f64_or_default("avsync", "max_drift_ms", 500.0) / 1000.0,
            max_ahead_ms: load_f64_or_default("avsync", "max_ahead_ms", 80.0),
            max_behind_ms: load_f64_or_default("avsync", "max_behind_ms", 150.0),
        }
    }

    /// Habilitar o deshabilitar el modo solo debug (cuando es true, siempre devuelve Play)
    pub fn set_debug_only(&mut self, debug: bool) {
        self.debug_only = debug;
    }

    /// Updatear el mapping de sincronizacion de video desde un SR recibido
    pub fn update_video_mapping(&mut self, ntp_timestamp: u64, rtp_timestamp: u32) {
        let logger = Logger::new("AVSYNC", "media_call.log");
        let ntp_secs = {
            let seconds = (ntp_timestamp >> 32) as f64;
            let fraction = (ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
            seconds + fraction
        };
        self.video_mapping = Some(SyncMapping::new(
            ntp_timestamp,
            rtp_timestamp,
            VIDEO_CLOCK_RATE,
        ));
        logger.info(&format!(
            "VIDEO SR received: NTP=0x{:016X} ({:.3}s), RTP={}",
            ntp_timestamp, ntp_secs, rtp_timestamp
        ));
        self.check_sync_ready();
    }

    /// Updatear el mapping de sincronizacion de audio desde un SR recibido
    pub fn update_audio_mapping(&mut self, ntp_timestamp: u64, rtp_timestamp: u32) {
        let logger = Logger::new("AVSYNC", "media_call.log");
        let ntp_secs = {
            let seconds = (ntp_timestamp >> 32) as f64;
            let fraction = (ntp_timestamp & 0xFFFFFFFF) as f64 / (1u64 << 32) as f64;
            seconds + fraction
        };

        // Calcular y aplicar la correccion de drift si tenemos una referencia previa
        self.apply_drift_correction(ntp_secs);

        self.audio_mapping = Some(SyncMapping::new(
            ntp_timestamp,
            rtp_timestamp,
            AUDIO_CLOCK_RATE,
        ));
        self.last_sr_time = Some(Instant::now());
        logger.info(&format!(
            "AUDIO SR received: NTP=0x{:016X} ({:.3}s), RTP={}",
            ntp_timestamp, ntp_secs, rtp_timestamp
        ));

        if self.first_audio_ntp.is_none() {
            self.first_audio_ntp = Some(ntp_secs);
            self.audio_start_time = Some(Instant::now());
            logger.info(&format!(
                "Audio playout tracking initialized at NTP={:.3}s",
                ntp_secs
            ));
        }

        self.check_sync_ready();
    }

    fn apply_drift_correction(&mut self, ntp_secs: f64) {
        if let (Some(first_ntp), Some(start_time)) = (self.first_audio_ntp, self.audio_start_time) {
            let elapsed = start_time.elapsed().as_secs_f64();
            let expected_ntp = first_ntp + elapsed + self.drift_correction_secs;
            let actual_ntp = ntp_secs;
            let drift = actual_ntp - expected_ntp;

            // Solamente aplicar correccion si el drift es significativo pero no enorme
            if drift.abs() > self.min_drift_secs && drift.abs() < self.max_drift_secs {
                self.drift_correction_secs += drift;
            }
        }
    }

    fn check_sync_ready(&mut self) {
        let video_ok = self
            .video_mapping
            .as_ref()
            .map(|m| m.is_valid(self.max_mapping_age_secs))
            .unwrap_or(false);

        let audio_ok = self
            .audio_mapping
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

    /// Convertir un video RTP timestamp a tiempo NTP
    pub fn video_rtp_to_ntp(&self, rtp_timestamp: u32) -> Option<f64> {
        self.video_mapping
            .as_ref()
            .filter(|m| m.is_valid(self.max_mapping_age_secs))
            .map(|m| m.rtp_to_ntp_seconds(rtp_timestamp))
    }

    /// Convertir un audio RTP timestamp a tiempo NTP
    pub fn audio_rtp_to_ntp(&self, rtp_timestamp: u32) -> Option<f64> {
        self.audio_mapping
            .as_ref()
            .filter(|m| m.is_valid(self.max_mapping_age_secs))
            .map(|m| m.rtp_to_ntp_seconds(rtp_timestamp))
    }

    /// Obtener el tiempo NTP actual de reproduccion de audio (interpolado desde el reloj local con correccion de drift)
    pub fn get_current_audio_ntp(&self) -> Option<f64> {
        match (self.first_audio_ntp, self.audio_start_time) {
            (Some(first_ntp), Some(start_time)) => {
                let elapsed = start_time.elapsed().as_secs_f64();
                Some(first_ntp + elapsed + self.drift_correction_secs)
            }
            _ => None,
        }
    }

    /// Calcular el offset de sincronización para un frame de video dado el timestamp RTP del video
    pub fn calculate_video_sync_offset(&self, video_rtp_timestamp: u32) -> Option<f64> {
        let video_ntp = self.video_rtp_to_ntp(video_rtp_timestamp)?;
        let audio_ntp = self.get_current_audio_ntp()?;

        Some(video_ntp - audio_ntp)
    }

    /// Determinar si un frame de video debe ser mostrado, esperado o dropeado
    /// basado en audio sync
    pub fn get_sync_decision(&self, video_rtp_timestamp: u32) -> SyncDecision {
        let logger = Logger::new("AVSYNC", "media_call.log");

        // Si sync no esta lista, reproducir el video
        if !self.sync_ready {
            logger.debug("Sync not ready");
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

                // Limites para mostrar o dropear frames - mas tolerante para reducir la perdida de frames
                let max_ahead = self.max_ahead_ms;
                let max_behind = -self.max_behind_ms; // Negativo porque atrasado es offset negativo

                let decision = if offset_ms > max_ahead {
                    SyncDecision::Wait((offset_ms - max_ahead) as u64)
                } else if offset_ms < max_behind {
                    SyncDecision::Drop
                } else {
                    SyncDecision::Play
                };

                // Loggear cada decision para debugging
                logger.debug(&format!(
                    "SYNC DECISION: offset={:.1}ms -> {:?}",
                    offset_ms,
                    decision
                ));

                if self.debug_only {
                    return SyncDecision::Play;
                }

                decision
            }
            None => {
                logger.debug("No sync offset available, playing");
                SyncDecision::Play
            }
        }
    }

    /// Checkear si la sync esta lista (tenemos mappings validos para ambos streams)
    pub fn is_sync_ready(&self) -> bool {
        self.sync_ready
    }

    /// Obtener el estado de la sync para logging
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

/// Decision sobre como manejar un frame de video basado en sincronizacion A/V
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SyncDecision {
    /// Reproducir el frame ahora
    Play,
    /// Esperar esta cantidad de milisegundos antes de reproducir
    Wait(u64),
    /// Dropear the frame (demasiado tarde)
    Drop,
}

/// tipo compartido para avsyncmanager con acceso concurrente
pub type SharedAVSync = Arc<RwLock<AVSyncManager>>;

/// crea un nuevo avsyncmanager compartido
pub fn create_shared_avsync() -> SharedAVSync {
    Arc::new(RwLock::new(AVSyncManager::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rtp_to_ntp_conversion() {
        // Simular un SR con NTP = 1000.0 segundos, RTP = 90000
        let mapping = SyncMapping::new(
            1000u64 << 32, // NTP secs = 1000
            90000,         // RTP timestamp
            90000,         // Video clock rate
        );

        // RTP 90000 -> NTP 1000.0
        let ntp = mapping.rtp_to_ntp_seconds(90000);
        assert!((ntp - 1000.0).abs() < 0.001);

        // RTP 180000 (1 sec dsp a 90kHz) -> NTP 1001.0
        let ntp = mapping.rtp_to_ntp_seconds(180000);
        assert!((ntp - 1001.0).abs() < 0.001);

        // RTP 45000 (0.5 sec antes) -> NTP 999.5
        let ntp = mapping.rtp_to_ntp_seconds(45000);
        assert!((ntp - 999.5).abs() < 0.001);
    }

    #[test]
    fn test_audio_video_sync() {
        let mut sync = AVSyncManager::new();

        // Ambos streams reportan SR en el mismo tiempo NTP (1000.0)
        // Video RTP = 90000, Audio RTP = 48000
        sync.update_video_mapping(1000u64 << 32, 90000);
        sync.update_audio_mapping(1000u64 << 32, 48000);

        assert!(sync.is_sync_ready());

        // Video frame con RTP 90000 y Audio con RTP 48000 deberían estar sincronizados
        let video_ntp = sync.video_rtp_to_ntp(90000).unwrap();
        let audio_ntp = sync.audio_rtp_to_ntp(48000).unwrap();
        assert!((video_ntp - audio_ntp).abs() < 0.001);

        // Video frame 1 segundo desp (RTP 180000)
        // Audio 1 segundo despues (RTP 96000)
        let video_ntp = sync.video_rtp_to_ntp(180000).unwrap();
        let audio_ntp = sync.audio_rtp_to_ntp(96000).unwrap();
        assert!((video_ntp - audio_ntp).abs() < 0.001);
    }
}
