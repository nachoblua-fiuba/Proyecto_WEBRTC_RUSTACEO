use crate::config::utils::{load_int_or_default, load_usize_or_default};
use crate::logging::logger::Logger;
use crate::media_capture_and_processing::avsync::{SharedAVSync, SyncDecision};
use crate::media_capture_and_processing::framergb8::FrameRgb8;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// frame con su timestamp rtp para sincronizacion a/v
pub struct TimestampedFrame {
    pub frame: FrameRgb8,
    pub rtp_timestamp: u32,
}

/// buffer de jitter para suavizar variaciones en la llegada de frames
pub struct FrameJitterBuffer {
    buffer: VecDeque<TimestampedFrame>,
    min_frames: usize,
    max_capacity: usize,
    buffering: bool,
    buffering_start: Option<Instant>,
    initial_delay: Duration,

    // A/V sync manager (opcional)
    avsync: Option<SharedAVSync>,

    // stats
    total_pushes: u64,
    total_pops: u64,
    total_drops: u64,
    total_sync_waits: u64,
    total_sync_drops: u64,
    // buffering dinamico - se usan los underruns recientes para ajustar min_frames
    recent_underruns: u32,
    last_underrun_check: Option<Instant>,
    // periodo de gracia desp del buffering para prevenir drops inmediatos por sincronizacion
    buffering_grace_until: Option<Instant>,
    last_displayed_rtp: Option<u32>,
    last_display_time: Option<Instant>,
    // configuracion cargada desde config
    grace_period_ms: u64,
    max_rtp_pacing_wait_ms: u64,
    underrun_check_interval: Duration,
    underrun_threshold: u32,
}

impl FrameJitterBuffer {
    /// crea un nuevo jitter buffer con el delay inicial especificado
    pub fn new(initial_delay: Duration) -> Self {
        let max_capacity = load_usize_or_default("media", "jitter_buffer_capacity", 10);
        let min_frames = load_usize_or_default("media", "jitter_min_frames", 2);
        let grace_period_ms = load_int_or_default("media", "grace_period_ms", 200);
        let max_rtp_pacing_wait_ms = load_int_or_default("media", "max_rtp_pacing_wait_ms", 200);
        let underrun_check_interval_secs =
            load_int_or_default("media", "underrun_check_interval_secs", 10);
        let underrun_threshold = load_usize_or_default("media", "underrun_threshold", 5) as u32;

        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        logger.info(&format!("Init: initial_delay={:?}", initial_delay));
        Self {
            buffer: VecDeque::with_capacity(max_capacity),
            min_frames,
            max_capacity,
            buffering: true,
            buffering_start: None,
            initial_delay,
            avsync: None,
            total_pushes: 0,
            total_pops: 0,
            total_drops: 0,
            total_sync_waits: 0,
            total_sync_drops: 0,
            recent_underruns: 0,
            last_underrun_check: None,
            buffering_grace_until: None,
            last_displayed_rtp: None,
            last_display_time: None,
            grace_period_ms,
            max_rtp_pacing_wait_ms,
            underrun_check_interval: Duration::from_secs(underrun_check_interval_secs),
            underrun_threshold,
        }
    }

    /// Crear un nuevo jitter buffer con soporte de sincronizacion A/V
    pub fn with_avsync(initial_delay: Duration, avsync: SharedAVSync) -> Self {
        let mut buffer = Self::new(initial_delay);
        buffer.avsync = Some(avsync);
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");
        logger.info("A/V sync enabled");
        buffer
    }

    /// Push a frame con su timestamp RTP correspondiente
    pub fn push_with_timestamp(&mut self, frame: FrameRgb8, rtp_timestamp: u32) {
        self.total_pushes += 1;
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");

        // iniciar buffering
        if self.buffering_start.is_none() {
            self.buffering_start = Some(Instant::now());
            logger.info(&format!(
                "buffering iniciado, esperando {:?}",
                self.initial_delay
            ));
        }

        // descartar el mas viejo si esta lleno
        if self.buffer.len() >= self.max_capacity {
            self.buffer.pop_front();
            self.total_drops += 1;
            if self.total_drops % 10 == 1 {
                logger.info(&format!(
                    "overflow, descartado el mas viejo (descarte #{})",
                    self.total_drops
                ));
            }
        }

        self.buffer.push_back(TimestampedFrame {
            frame,
            rtp_timestamp,
        });
    }

    /// Pushear un frame sin timestamp (compatibilidad con no uso de sincronizacion A/V)
    pub fn push(&mut self, frame: FrameRgb8) {
        self.push_with_timestamp(frame, 0);
    }

    /// Intenta salir del modo buffering si se cumplen las condiciones
    /// Devuelve true si debemos continuar (ya no estamos en buffering), false si debemos esperar
    fn try_exit_buffering(&mut self, logger: &Logger) -> bool {
        if !self.buffering {
            return true;
        }

        if let Some(start) = self.buffering_start {
            let elapsed = start.elapsed();
            let have_enough = self.buffer.len() >= self.min_frames;
            let delay_passed = elapsed >= self.initial_delay;

            if have_enough && delay_passed {
                self.buffering = false;
                // Establecer un periodo de gracia donde no se descartarán frames por sincronización
                self.buffering_grace_until =
                    Some(Instant::now() + Duration::from_millis(self.grace_period_ms));
                logger.info(&format!(
                    "buffering completo: {} frames, {:?} transcurridos",
                    self.buffer.len(),
                    elapsed
                ));
                return true;
            }
        }
        false
    }

    /// Verifica si estamos en el periodo de gracia post-buffering
    fn is_in_grace_period(&self) -> bool {
        self.buffering_grace_until
            .map(|t| Instant::now() < t)
            .unwrap_or(false)
    }

    /// Chequea si es demasiado temprano para mostrar el siguiente frame basado en RTP timestamps
    /// Devuelve Some(wait_ms) si debemos esperar, None si podemos continuar
    fn check_rtp_pacing(&self) -> Option<u64> {
        if let (Some(last_rtp), Some(last_time)) = (self.last_displayed_rtp, self.last_display_time)
            && let Some(front) = self.buffer.front()
        {
            let current_rtp = front.rtp_timestamp;
            // Calcular dif de tiempo basado en timestamps RTP (reloj de 90kHz para video)
            let rtp_diff = current_rtp.wrapping_sub(last_rtp) as i32;
            if rtp_diff > 0 {
                let expected_delay_ms = (rtp_diff as f64 / 90.0) as u64; // 90kHz -> ms
                let elapsed_ms = last_time.elapsed().as_millis() as u64;

                if elapsed_ms < expected_delay_ms {
                    let wait_ms = expected_delay_ms - elapsed_ms;
                    // Solo esperar si es razonable para evitar frames atascados
                    if wait_ms > 2 && wait_ms < self.max_rtp_pacing_wait_ms {
                        return Some(wait_ms);
                    }
                }
            }
        }
        None
    }

    /// Obtiene la decision de sync para el frame del frente del buffer
    fn get_sync_decision_for_front(&self) -> Option<SyncDecision> {
        if let Some(ref avsync) = self.avsync
            && let Ok(sync_manager) = avsync.read()
        {
            let front_ts = self.buffer.front().map(|f| f.rtp_timestamp).unwrap_or(0);
            return Some(sync_manager.get_sync_decision(front_ts));
        }
        None
    }

    /// Procesa el loop de decisiones de sync, descartando frames viejos segun sea necesario
    /// Devuelve Some(wait_ms) si debemos esperar, None si tenemos un frame listo
    fn process_sync_loop(&mut self, in_grace_period: bool, logger: &Logger) -> Option<u64> {
        loop {
            if self.buffer.is_empty() {
                return None;
            }

            let sync_decision = self.get_sync_decision_for_front();

            match sync_decision {
                Some(SyncDecision::Wait(ms)) => {
                    // Durante el periodo de gracia, simplemente mostramos el proximo frame
                    if in_grace_period {
                        return None;
                    }
                    self.total_sync_waits += 1;
                    if self.total_sync_waits % 100 == 1 {
                        logger.info(&format!(
                            "A/V sync: waiting {}ms for audio (wait #{})",
                            ms, self.total_sync_waits
                        ));
                    }
                    return Some(ms);
                }
                Some(SyncDecision::Drop) => {
                    // Durante el periodo de gracia, no descartamos, simplemente mostramos
                    if in_grace_period {
                        return None;
                    }
                    // Descartamos este frame - es demasiado viejo
                    self.buffer.pop_front();
                    self.total_sync_drops += 1;
                    if self.total_sync_drops % 10 == 1 {
                        logger.info(&format!(
                            "A/V sync: dropped late frame (drop #{})",
                            self.total_sync_drops
                        ));
                    }
                    continue;
                }
                Some(SyncDecision::Play) | None => {
                    return None;
                }
            }
        }
    }

    /// Maneja el underrun y el buffering adaptativo
    fn handle_underrun(&mut self, logger: &Logger) {
        logger.info("underrun, re-buffering");
        self.buffering = true;
        self.buffering_start = None;

        self.recent_underruns += 1;
        let now = Instant::now();

        // Reseteamos el contador de underrun periodicamente
        if let Some(last_check) = self.last_underrun_check {
            if now.duration_since(last_check) > self.underrun_check_interval {
                // Si tuvimos muchos underruns, aumentamos min_frames (hasta max_capacity/2)
                if self.recent_underruns > self.underrun_threshold
                    && self.min_frames < self.max_capacity / 2
                {
                    self.min_frames += 1;
                    logger.info(&format!(
                        "Adaptive buffer: increased min_frames to {} (had {} underruns)",
                        self.min_frames, self.recent_underruns
                    ));
                }
                self.recent_underruns = 0;
                self.last_underrun_check = Some(now);
            }
        } else {
            self.last_underrun_check = Some(now);
        }
    }

    /// Obtener el siguiente frame si esta listo, considerando la sincronizacion A/V
    /// Devuelve (frame, should_wait_ms) donde should_wait_ms es Some si debemos esperar
    pub fn pop_with_sync(&mut self) -> (Option<FrameRgb8>, Option<u64>) {
        let logger = Logger::new("JITTER-BUFFER", "media_call.log");

        // en fase de buffering?
        if !self.try_exit_buffering(&logger) {
            return (None, None);
        }

        // tenemos un frame para mostrar?
        if self.buffer.is_empty() {
            return (None, None);
        }

        // checkeamos si es demasiado temprano para mostrar el siguiente frame
        if let Some(wait_ms) = self.check_rtp_pacing() {
            return (None, Some(wait_ms));
        }

        // Checkeamos la decision de sync si avsync esta habilitado
        let in_grace_period = self.is_in_grace_period();
        if let Some(wait_ms) = self.process_sync_loop(in_grace_period, &logger) {
            return (None, Some(wait_ms));
        }

        // obtener frame
        if let Some(timestamped) = self.buffer.pop_front() {
            self.total_pops += 1;
            self.last_displayed_rtp = Some(timestamped.rtp_timestamp);
            self.last_display_time = Some(Instant::now());

            // underrun cuando el buffer está vacío
            if self.buffer.is_empty() {
                self.handle_underrun(&logger);
            }

            return (Some(timestamped.frame), None);
        }

        (None, None)
    }

    /// obtener el proximo frame si esta listo (backwards compatibility)
    pub fn pop(&mut self) -> Option<FrameRgb8> {
        let (frame, _wait) = self.pop_with_sync();
        frame
    }

    /// stats del buffer: (pushes, pops, drops, tamano_actual)
    pub fn get_stats(&self) -> (u64, u64, u64, usize) {
        (
            self.total_pushes,
            self.total_pops,
            self.total_drops,
            self.buffer.len(),
        )
    }

    /// Extended stats including sync info
    pub fn get_extended_stats(&self) -> (u64, u64, u64, u64, u64, usize) {
        (
            self.total_pushes,
            self.total_pops,
            self.total_drops,
            self.total_sync_waits,
            self.total_sync_drops,
            self.buffer.len(),
        )
    }

    /// cantidad actual de frames en el buffer
    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    /// verifica si el buffer esta vacio
    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }
}
