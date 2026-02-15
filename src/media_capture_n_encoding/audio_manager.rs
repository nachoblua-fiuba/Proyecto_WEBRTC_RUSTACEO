use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use opus::{Application, Channels, Decoder, Encoder};
use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

// Configuración igual a tu prueba
const SAMPLE_RATE: u32 = 48000;
const FRAME_SIZE: usize = 480; // 10ms a 48kHz (baja latencia)

pub struct AudioDevices {
    pub input: cpal::Device,
    pub output: cpal::Device,
}

pub struct AudioManager {
    encoder: Arc<Mutex<Encoder>>,
    decoder: Arc<Mutex<Decoder>>,
    output_buffer: Arc<Mutex<VecDeque<f32>>>,
}

impl AudioManager {
    pub fn new() -> Result<Self, String> {
        // Inicializar Opus igual que en tu prueba
        let encoder = Encoder::new(SAMPLE_RATE, Channels::Mono, Application::Voip)
            .map_err(|e| format!("Error Opus Encoder: {}", e))?;

        let decoder = Decoder::new(SAMPLE_RATE, Channels::Mono)
            .map_err(|e| format!("Error Opus Decoder: {}", e))?;

        Ok(Self {
            encoder: Arc::new(Mutex::new(encoder)),
            decoder: Arc::new(Mutex::new(decoder)),
            output_buffer: Arc::new(Mutex::new(VecDeque::with_capacity(SAMPLE_RATE as usize))),
        })
    }

    pub fn get_devices_by_index(
        input_idx: Option<usize>,
        output_idx: Option<usize>
    ) -> Result<(cpal::Device, cpal::Device), String> {
        let host = cpal::default_host();
        
        // Input
        let input = if let Some(idx) = input_idx {
            host.input_devices()
                .map_err(|error| error.to_string())?
                .nth(idx)
                .ok_or("Índice de input inválido")?
        } else {
            host.default_input_device()
                .ok_or("No hay dispositivo de entrada")?
        };
        
        // Output
        let output = if let Some(idx) = output_idx {
            host.output_devices()
                .map_err(|error| error.to_string())?
                .nth(idx)
                .ok_or("Índice de output inválido")?
        } else {
            host.default_output_device()
                .ok_or("No hay dispositivo de salida")?
        };
        
        Ok((input, output))
    }

    pub fn list_input_devices() -> Result<Vec<String>, String> {
        let host = cpal::default_host();
        host.input_devices()
            .map_err(|error| error.to_string())?
            .map(|device| Ok(device.name().unwrap_or("Desconocido".to_string())))
            .collect()
    }
    
    pub fn list_output_devices() -> Result<Vec<String>, String> {
        let host = cpal::default_host();
        host.output_devices()
            .map_err(|error| error.to_string())?
            .map(|device| Ok(device.name().unwrap_or("Desconocido".to_string())))
            .collect()
    }

    /// Ésta es la función clave: Pregunta en la consola igual que tu prueba
    pub fn select_devices_interactive() -> Result<(cpal::Device, cpal::Device), String> {
        let host = cpal::default_host();

        println!("\n=== CONFIGURACIÓN DE AUDIO (RoomRTC) ===");

        // --- SELECCIÓN DE INPUT ---
        println!("\nDispositivos de ENTRADA disponibles:");
        let input_devices: Vec<_> = host.input_devices().map_err(|e| e.to_string())?.collect();
        
        if input_devices.is_empty() {
            return Err("No se encontraron micrófonos".to_string());
        }

        for (i, device) in input_devices.iter().enumerate() {
            println!("  [{}] {}", i, device.name().unwrap_or("Desconocido".to_string()));
        }

        print!("\nSelecciona dispositivo de ENTRADA (número, o Enter para default): ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        let mut input_choice = String::new();
        io::stdin().read_line(&mut input_choice).map_err(|e| e.to_string())?;

        let input_device = if input_choice.trim().is_empty() {
            host.default_input_device().ok_or("No hay input default")?
        } else {
            let idx: usize = input_choice.trim().parse().map_err(|_| "Índice inválido")?;
            input_devices.into_iter().nth(idx).ok_or("Índice fuera de rango")?
        };

        // --- SELECCIÓN DE OUTPUT ---
        println!("\nDispositivos de SALIDA disponibles:");
        let output_devices: Vec<_> = host.output_devices().map_err(|e| e.to_string())?.collect();
        
        if output_devices.is_empty() {
            return Err("No se encontraron parlantes".to_string());
        }

        for (i, device) in output_devices.iter().enumerate() {
            println!("  [{}] {}", i, device.name().unwrap_or("Desconocido".to_string()));
        }

        print!("Selecciona dispositivo de SALIDA (número, o Enter para default): ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        let mut output_choice = String::new();
        io::stdin().read_line(&mut output_choice).map_err(|e| e.to_string())?;

        let output_device = if output_choice.trim().is_empty() {
            host.default_output_device().ok_or("No hay output default")?
        } else {
            let idx: usize = output_choice.trim().parse().map_err(|_| "Índice inválido")?;
            output_devices.into_iter().nth(idx).ok_or("Índice fuera de rango")?
        };

        println!("\n✅ Audio Configurado:");
        println!("   Input: {}", input_device.name().unwrap_or_default());
        println!("   Output: {}", output_device.name().unwrap_or_default());
        println!("----------------------------------------\n");

        Ok((input_device, output_device))
    }

    pub fn start_capture(
        &self,
        device: cpal::Device, // Recibe el dispositivo ya seleccionado
        opus_sender: std::sync::mpsc::SyncSender<Vec<u8>>,
    ) -> Result<cpal::Stream, String> {
        // Usar la config por defecto del dispositivo (esto soluciona el error de ALSA)
        let config: cpal::StreamConfig = device.default_input_config().map_err(|e| e.to_string())?.into();
        let channels = config.channels as usize;
        let encoder = self.encoder.clone();

        // Buffer interno igual a tu prueba
        let mut pcm_buffer: Vec<i16> = Vec::with_capacity(FRAME_SIZE * channels);

        let stream = device.build_input_stream(
            &config,
            move |data: &[f32], _: &_| {
                let mut enc = encoder.lock().unwrap();

                // Convertir f32 a i16
                for chunk in data.chunks(channels) {
                    if let Some(&sample) = chunk.first() { // Tomar solo el primer canal (Mono)
                        let s = (sample.clamp(-1.0, 1.0) * 32767.0) as i16;
                        pcm_buffer.push(s);

                        // Cuando llegamos al tamaño del frame (480 samples = 10ms)
                        if pcm_buffer.len() == FRAME_SIZE {
                            match enc.encode_vec(&pcm_buffer, 4000) {
                                Ok(encoded) => {
                                    // Enviar al hilo de red
                                    let _ = opus_sender.try_send(encoded);
                                },
                                Err(e) => eprintln!("Opus encode error: {}", e),
                            }
                            pcm_buffer.clear();
                        }
                    }
                }
            },
            |err| eprintln!("Error Input Stream: {}", err),
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    pub fn start_playback(
        &self, 
        device: cpal::Device // Recibe el dispositivo ya seleccionado
    ) -> Result<cpal::Stream, String> {
        let config: cpal::StreamConfig = device.default_output_config().map_err(|e| e.to_string())?.into();
        let channels = config.channels as usize;
        let output_buffer = self.output_buffer.clone();

        // Lógica de reproducción igual a tu prueba (con Jitter Buffer simple)
        let stream = device.build_output_stream(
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
            |err| eprintln!("Error Output Stream: {}", err),
            None
        ).map_err(|e| e.to_string())?;

        stream.play().map_err(|e| e.to_string())?;
        Ok(stream)
    }

    /// Recibe payload OPUS desde la red, decodifica y mete al buffer de salida
    pub fn push_opus_packet(&self, payload: &[u8]) {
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
                },
                Err(e) => eprintln!("Error decoding Opus: {}", e),
            }
        }
    }
}