use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use opus::{Application, Channels, Decoder, Encoder};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use crate::logger::logger::Logger;

pub struct AudioManager {
    encoder: Arc<Mutex<Encoder>>,
    decoder: Arc<Mutex<Decoder>>,
    // Buffer para reproducción (Jitter Buffer simple)
    output_buffer: Arc<Mutex<VecDeque<f32>>>,
}

impl AudioManager {
    pub fn new() -> Result<Self, String> {
        let sample_rate = 48000;
        let channels = Channels::Mono;

        let encoder = Encoder::new(sample_rate, channels, Application::Voip)
            .map_err(|e| format!("Error creando Opus Encoder: {}", e))?;

        let decoder = Decoder::new(sample_rate, channels)
            .map_err(|e| format!("Error creando Opus Decoder: {}", e))?;

        Ok(Self {
            encoder: Arc::new(Mutex::new(encoder)),
            decoder: Arc::new(Mutex::new(decoder)),
            output_buffer: Arc::new(Mutex::new(VecDeque::with_capacity(48000))), // 1 seg buffer
        })
    }

    /// Lista los dispositivos disponibles en el log para que el usuario sepa qué índice poner en app.conf
    pub fn list_devices() {
        let logger = Logger::new("AUDIO_DEVICES", "media_call.log");
        let host = cpal::default_host();

        logger.info("--- INPUT DEVICES ---");
        if let Ok(devices) = host.input_devices() {
            for (i, dev) in devices.enumerate() {
                let name = dev.name().unwrap_or("Unknown".to_string());
                logger.info(&format!("[{}] {}", i, name));
            }
        }

        logger.info("--- OUTPUT DEVICES ---");
        if let Ok(devices) = host.output_devices() {
            for (i, dev) in devices.enumerate() {
                let name = dev.name().unwrap_or("Unknown".to_string());
                logger.info(&format!("[{}] {}", i, name));
            }
        }
    }

    /// Helper para seleccionar dispositivo por índice
    fn get_device(is_input: bool, index: usize) -> Result<cpal::Device, String> {
        let host = cpal::default_host();
        let mut devices = if is_input {
            host.input_devices().map_err(|e| e.to_string())?
        } else {
            host.output_devices().map_err(|e| e.to_string())?
        };

        if let Some(device) = devices.nth(index) {
            Ok(device)
        } else {
            // Si el índice falla, fallback al default
            if is_input {
                host.default_input_device().ok_or("No default input device".into())
            } else {
                host.default_output_device().ok_or("No default output device".into())
            }
        }
    }

    pub fn start_capture(
        &self,
        device_index: usize,
        opus_sender: std::sync::mpsc::SyncSender<Vec<u8>>,
    ) -> Result<cpal::Stream, String> {
        let logger = Logger::new("AUDIO_CAPTURE", "media_call.log");
        let device = Self::get_device(true, device_index)?;
        let name = device.name().unwrap_or("Unknown".into());
        logger.info(&format!("Usando dispositivo de entrada: {}", name));

        // Configuración forzada a 48kHz si es posible, o default
        let mut config: cpal::StreamConfig = device.default_input_config().map_err(|e| e.to_string())?.into();
        // Intentar forzar 48000Hz y 1 canal si el dispositivo lo soporta, 
        // pero por seguridad usamos la default y asumimos que CPAL hace el resampling o el OS.
        // Lo importante es la logica de conversion de datos.
        // NOTA: Para Opus, lo ideal es enviar chunks de 10ms (480 samples) o 20ms (960 samples).
        
        let encoder = self.encoder.clone();
        let err_fn = |err| eprintln!("Error en audio input stream: {}", err);
        
        let channels = config.channels as usize;
        let mut pcm_buffer: Vec<i16> = Vec::with_capacity(960); // Buffer para acumular 20ms

        let stream = device.build_input_stream(
            &config,
            move |data: &[f32], _: &_| {
                let mut enc = encoder.lock().unwrap();
                
                // Extraer canal mono y convertir a i16
                for frame in data.chunks(channels) {
                    if let Some(&sample) = frame.first() {
                        let s = (sample.clamp(-1.0, 1.0) * 32767.0) as i16;
                        pcm_buffer.push(s);

                        // Cuando tenemos 960 samples (20ms a 48kHz), codificamos
                        if pcm_buffer.len() == 960 {
                            match enc.encode_vec(&pcm_buffer, 4000) {
                                Ok(encoded_bytes) => {
                                    let _ = opus_sender.try_send(encoded_bytes);
                                },
                                Err(e) => eprintln!("Opus encode error: {}", e),
                            }
                            pcm_buffer.clear();
                        }
                    }
                }
            },
            err_fn,
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    pub fn start_playback(&self, device_index: usize) -> Result<cpal::Stream, String> {
        let logger = Logger::new("AUDIO_PLAYBACK", "media_call.log");
        let device = Self::get_device(false, device_index)?;
        let name = device.name().unwrap_or("Unknown".into());
        logger.info(&format!("Usando dispositivo de salida: {}", name));

        let config: cpal::StreamConfig = device.default_output_config().map_err(|e| e.to_string())?.into();
        let channels = config.channels as usize;
        
        let output_buffer = self.output_buffer.clone();

        let stream = device.build_output_stream(
            &config,
            move |data: &mut [f32], _: &_| {
                let mut buffer = output_buffer.lock().unwrap();
                
                for frame in data.chunks_mut(channels) {
                    let sample = buffer.pop_front().unwrap_or(0.0);
                    for out_sample in frame.iter_mut() {
                        *out_sample = sample; // Copiar mono a todos los canales
                    }
                }
            },
            |err| eprintln!("Error output audio: {}", err),
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    /// Recibe payload OPUS (desde la red), lo decodifica y lo mete al buffer de reproducción.
    pub fn push_opus_packet(&self, payload: &[u8]) {
        if let Ok(mut dec) = self.decoder.lock() {
            let mut pcm_i16 = [0i16; 5760]; // Espacio suficiente (hasta 120ms)
            
            // Decodificar
            // IMPORTANTE: Manejar Packet Loss (PLC) si payload está vacío (opcional)
            match dec.decode(payload, &mut pcm_i16, false) {
                Ok(len) => {
                    let mut buffer = self.output_buffer.lock().unwrap();
                    // Convertir i16 -> f32 y pushear al jitter buffer
                    for &s in &pcm_i16[..len] {
                        buffer.push_back(s as f32 / 32768.0);
                    }
                    
                    // Límite de seguridad para evitar latencia infinita
                    if buffer.len() > 48000 * 1 { // Max 1 segundo
                         buffer.drain(0..4800); // Tirar 100ms viejos
                    }
                },
                Err(e) => eprintln!("Error decoding Opus: {}", e),
            }
        }
    }
}