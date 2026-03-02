use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use opus::{Application, Channels, Decoder, Encoder};
use std::collections::VecDeque;
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use crate::logging::logger::Logger;

// Configuración igual a tu prueba
const SAMPLE_RATE: u32 = 48000;
const FRAME_SIZE: usize = 480; // 10ms a 48kHz (baja latencia)

/// trait para captura de audio desde un dispositivo de entrada
pub trait AudioCapture: Send + Sync {
    type InputDevice;
    type CaptureStream;

    fn start_capture(
        &self,
        device: Self::InputDevice,
        opus_sender: SyncSender<Vec<u8>>,
    ) -> Result<Self::CaptureStream, String>;
}

/// trait para reproduccion de audio en un dispositivo de salida
pub trait AudioPlayback: Send + Sync {
    type OutputDevice;
    type PlaybackStream;

    fn start_playback(&self, device: Self::OutputDevice) -> Result<Self::PlaybackStream, String>;

    fn push_opus_packet(&self, payload: &[u8]);
}

/// trait para obtener dispositivos de audio del sistema
pub trait AudioDeviceProvider {
    type InputDevice;
    type OutputDevice;

    fn get_default_devices() -> Result<(Self::InputDevice, Self::OutputDevice), String>;
}

/// contenedor de dispositivos de audio de entrada y salida
pub struct AudioDevices {
    pub input: cpal::Device,
    pub output: cpal::Device,
}

/// administra la captura, codificacion y reproduccion de audio con opus
pub struct AudioManager {
    encoder: Arc<Mutex<Encoder>>,
    decoder: Arc<Mutex<Decoder>>,
    output_buffer: Arc<Mutex<VecDeque<f32>>>,
}

impl AudioManager {
    /// crea un nuevo audio manager con encoder y decoder opus
    pub fn new() -> Result<Self, String> {
        let logger = Logger::new("AUDIO-MANAGER", "media_call.log");
        // Inicializar Opus igual que en tu prueba
        let encoder = Encoder::new(SAMPLE_RATE, Channels::Mono, Application::Voip)
            .map_err(|e| {
                let err_msg = format!("Error Opus Encoder: {}", e);
                logger.error(&err_msg);
                err_msg
            })?;

        let decoder = Decoder::new(SAMPLE_RATE, Channels::Mono)
            .map_err(|e| {
                let err_msg = format!("Error Opus Decoder: {}", e);
                logger.error(&err_msg);
                err_msg
            })?;

        logger.info(&format!(
            "AudioManager inicializado: {}Hz, Mono, VoIP mode",
            SAMPLE_RATE
        ));

        Ok(Self {
            encoder: Arc::new(Mutex::new(encoder)),
            decoder: Arc::new(Mutex::new(decoder)),
            output_buffer: Arc::new(Mutex::new(VecDeque::with_capacity(SAMPLE_RATE as usize))),
        })
    }

    /// obtiene los dispositivos de audio por defecto del sistema
    pub fn get_default_devices() -> Result<(cpal::Device, cpal::Device), String> {

        let logger = Logger::new("AUDIO-MANAGER", "media_call.log");
        let host = cpal::default_host();

        let input = host
            .default_input_device()
            .ok_or_else(|| {
                let err = "No hay dispositivo de entrada por defecto";
                logger.error(err);
                err.to_string()
            })?;

        let output = host
            .default_output_device()
            .ok_or_else(|| {
                let err = "No hay dispositivo de salida por defecto";
                logger.error(err);
                err.to_string()
            })?;


        Ok((input, output))
    }
}

impl AudioDeviceProvider for AudioManager {
    type InputDevice = cpal::Device;
    type OutputDevice = cpal::Device;

    fn get_default_devices() -> Result<(Self::InputDevice, Self::OutputDevice), String> {
        AudioManager::get_default_devices()
    }
}

impl AudioCapture for AudioManager {
    type InputDevice = cpal::Device;
    type CaptureStream = cpal::Stream;

    fn start_capture(
        &self,
        device: Self::InputDevice,
        opus_sender: SyncSender<Vec<u8>>,
    ) -> Result<Self::CaptureStream, String> {
        // Usar la config por defecto del dispositivo (esto soluciona el error de ALSA)
        let config: cpal::StreamConfig = device
            .default_input_config()
            .map_err(|e| e.to_string())?
            .into();
        let channels = config.channels as usize;
        let encoder = self.encoder.clone();

        // Buffer interno igual a tu prueba
        let mut pcm_buffer: Vec<i16> = Vec::with_capacity(FRAME_SIZE * channels);
        let logger = Logger::new("AUDIO-CAPTURE", "media_call.log");
        let stream = device
            .build_input_stream(
                &config,
                move |data: &[f32], _: &_| {
                    let mut enc = encoder.lock().unwrap();

                    // Convertir f32 a i16
                    for chunk in data.chunks(channels) {
                        if let Some(&sample) = chunk.first() {
                            // Tomar solo el primer canal (Mono)
                            let s = (sample.clamp(-1.0, 1.0) * 32767.0) as i16;
                            pcm_buffer.push(s);

                            // Cuando llegamos al tamaño del frame (480 samples = 10ms)
                            if pcm_buffer.len() == FRAME_SIZE {
                                match enc.encode_vec(&pcm_buffer, 4000) {
                                    Ok(encoded) => {
                                        // Enviar al hilo de red
                                        let _ = opus_sender.try_send(encoded);
                                    }
                                    Err(e) =>logger.error(&format!("Opus encode error: {}", e)),
                                }
                                pcm_buffer.clear();
                            }
                        }
                    }
                },
                move |err| {
                    let logger = Logger::new("AUDIO-CAPTURE", "media_call.log");
                    logger.error(&format!("Error Input Stream: {}", err));
                },
                None,
            )
            .map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }
}

impl AudioPlayback for AudioManager {
    type OutputDevice = cpal::Device;
    type PlaybackStream = cpal::Stream;

    fn start_playback(&self, device: Self::OutputDevice) -> Result<Self::PlaybackStream, String> {
        let config: cpal::StreamConfig = device
            .default_output_config()
            .map_err(|e| e.to_string())?
            .into();
        let channels = config.channels as usize;
        let output_buffer = self.output_buffer.clone();

        // Lógica de reproducción igual a tu prueba (con Jitter Buffer simple)
        let stream = device
            .build_output_stream(
                &config,
                move |data: &mut [f32], _: &_| {
                    let mut buffer = output_buffer.lock().unwrap();

                    for chunk in data.chunks_mut(channels) {
                        if let Some(sample) = buffer.pop_front() {
                            for out_sample in chunk.iter_mut() {
                                *out_sample = sample; // Duplicar mono a estéreo si hace falta
                            }
                        } else {
                            // Silencio si no hay datos (Underrun)
                            for out_sample in chunk.iter_mut() {
                                *out_sample = 0.0;
                            }
                        }
                    }
                },
                move |err| {
                    let logger = Logger::new("AUDIO-CAPTURE", "media_call.log");
                    logger.error(&format!("Error output Stream: {}", err));
                },
                None,
            )
            .map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    /// Recibe payload OPUS desde la red, decodifica y mete al buffer de salida
    fn push_opus_packet(&self, payload: &[u8]) {
        let logger = Logger::new("AUDIO-CAPTURE", "media_call.log");
        if let Ok(mut dec) = self.decoder.lock() {
            let mut pcm_i16 = [0i16; 5760]; // Buffer grande

            // Decodificar igual a tu prueba
            // Nota: Podrías implementar decode_plc aquí si payload.is_empty(),
            // pero por ahora usemos decode normal para igualar tu prueba.
            match dec.decode(payload, &mut pcm_i16, false) {
                Ok(len) => {
                    let mut buffer = self.output_buffer.lock().unwrap();
                    for &s in &pcm_i16[..len] {
                        buffer.push_back(s as f32 / 32768.0);
                    }

                    // Limitar tamaño del buffer para no acumular latencia
                    // Max ~150ms buffer (7200 samples at 48kHz) to match video latency
                    const MAX_AUDIO_BUFFER: usize = 7200;
                    while buffer.len() > MAX_AUDIO_BUFFER {
                        buffer.pop_front(); // Drop oldest samples
                    }
                }
                Err(e) => logger.error(&format!("Error decoding Opus: {}", e)),
            }
        }
    }
}
