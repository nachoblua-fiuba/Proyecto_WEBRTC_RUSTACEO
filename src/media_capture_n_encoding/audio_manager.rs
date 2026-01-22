use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use opus::{Application, Channels, Decoder, Encoder};
use std::sync::{Arc, Mutex};
use std::collections::VecDeque;
use crate::logger::SimpleLogger;

pub struct AudioManager {
    encoder: Arc<Mutex<Encoder>>,
    decoder: Arc<Mutex<Decoder>>,
    sample_rate: u32,
    channels: u16,
}

impl AudioManager {
    pub fn new() -> Result<Self, String> {
        let sample_rate = 48000; // Leer de config idealmente
        let channels = Channels::Mono;

        let encoder = Encoder::new(sample_rate, channels, Application::Voip)
            .map_err(|e| format!("Error creando Opus Encoder: {}", e))?;
            
        let decoder = Decoder::new(sample_rate, channels)
            .map_err(|e| format!("Error creando Opus Decoder: {}", e))?;

        Ok(Self {
            encoder: Arc::new(Mutex::new(encoder)),
            decoder: Arc::new(Mutex::new(decoder)),
            sample_rate,
            channels: 1,
        })
    }

    /// Inicia la captura de micrófono.
    /// `sender` enviará los frames PCM Vec<i16> al hilo de SRTP para ser comprimidos y enviados.
    /// NOTA:  aca hacemos la compresión OPUS dentro del callback de cpal para minimizar latencia.
    pub fn start_capture(&self, opus_sender: std::sync::mpsc::SyncSender<Vec<u8>>) -> Result<cpal::Stream, String> {
        let host = cpal::default_host();
        let device = host.default_input_device().ok_or("No input device")?;
        let config: cpal::StreamConfig = device.default_input_config().map_err(|e| e.to_string())?.into();
        
        let encoder = self.encoder.clone();
        let err_fn = |err| eprintln!("Error en audio input stream: {}", err);
        
        // Buffer temporal para acumular samples hasta tener 960 (20ms)
        let mut pcm_buffer: Vec<i16> = Vec::with_capacity(960); 

        let stream = device.build_input_stream(
            &config,
            move |data: &[f32], _: &_| {
                let mut enc = encoder.lock().unwrap();
                
                for &sample in data {
                    // Convertir f32 a i16
                    let s = (sample.clamp(-1.0, 1.0) * 32767.0) as i16;
                    pcm_buffer.push(s);

                    if pcm_buffer.len() == 960 {
                        // Tenemos 20ms de audio, codificar
                        match enc.encode_vec(&pcm_buffer, 4000) {
                            Ok(encoded_bytes) => {
                                // Enviar al hilo de red. Si el canal está lleno, descartamos (drop) para no latencia
                                let _ = opus_sender.try_send(encoded_bytes);
                            },
                            Err(e) => eprintln!("Opus encode error: {}", e),
                        }
                        pcm_buffer.clear();
                    }
                }
            },
            err_fn,
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    /// Inicia la reproducción.
    /// Devuelve el stream y un Sender para inyectarle audio decodificado (PCM f32).
    pub fn start_playback(&self) -> Result<(cpal::Stream, std::sync::mpsc::Sender<Vec<f32>>), String> {
        let host = cpal::default_host();
        let device = host.default_output_device().ok_or("No output device")?;
        let config: cpal::StreamConfig = device.default_output_config().map_err(|e| e.to_string())?.into();

        let (tx, rx) = std::sync::mpsc::channel::<Vec<f32>>();
        let rx = Arc::new(Mutex::new(rx));
        
        // Buffer interno para el callback
        let mut queue: VecDeque<f32> = VecDeque::new();

        let stream = device.build_output_stream(
            &config,
            move |data: &mut [f32], _: &_| {
                if let Ok(rx_guard) = rx.try_lock() {
                     while let Ok(samples) = rx_guard.try_recv() {
                         queue.extend(samples);
                     }
                }

                for sample in data.iter_mut() {
                    *sample = queue.pop_front().unwrap_or(0.0);
                }
            },
            |err| eprintln!("Error output audio: {}", err),
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok((stream, tx))
    }
    
    // Helper para decodificar fuera del callback (en el hilo de decoding)
    pub fn decode_opus(&self, payload: &[u8]) -> Result<Vec<f32>, String> {
        let mut dec = self.decoder.lock().map_err(|_| "Lock error")?;
        let mut pcm_i16 = [0i16; 960]; // 20ms a 48kHz
        
        let len = dec.decode(payload, &mut pcm_i16, false).map_err(|e| e.to_string())?;
        
        // Convertir a f32 para cpal
        let pcm_f32: Vec<f32> = pcm_i16[..len].iter().map(|&s| s as f32 / 32768.0).collect();
        Ok(pcm_f32)
    }
}