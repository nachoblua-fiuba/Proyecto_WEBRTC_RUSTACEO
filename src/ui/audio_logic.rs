use crate::media_capture_n_encoding::audio_manager::AudioManager;
use std::collections::HashMap;

// Estructura para mantener la relación índice-nombre
#[derive(Clone, Debug)]
pub struct AudioDeviceInfo {
    pub cpal_index: usize,  // Índice real en cpal
    pub display_name: String, // Nombre a mostrar en UI
}

pub fn get_input_devices() -> Vec<AudioDeviceInfo> {
    let list = AudioManager::list_input_devices()
        .unwrap_or_else(|_| vec!["Error al listar dispositivos".to_string()]);
    
    process_device_list(list)
}

pub fn get_output_devices() -> Vec<AudioDeviceInfo> {
    let list = AudioManager::list_output_devices()
        .unwrap_or_else(|_| vec!["Error al listar dispositivos".to_string()]);
    
    process_device_list(list)
}

fn process_device_list(devices: Vec<String>) -> Vec<AudioDeviceInfo> {
    use std::collections::HashSet;
    
    let mut seen_cards = HashSet::new();
    let mut processed = Vec::new();
    
    for (original_index, device_name) in devices.iter().enumerate() {
        // Filtrar aliases de ALSA
        if is_alsa_plugin(device_name) {
            continue;
        }
        
        // Extraer identificador único
        let card_id = extract_card_id(device_name);
        
        // Evitar duplicados
        if !card_id.is_empty() && !seen_cards.insert(card_id.clone()) {
            continue;
        }
        
        // Extraer nombre legible del dispositivo
        let display_name = extract_friendly_name(device_name, &card_id);
        
        processed.push(AudioDeviceInfo {
            cpal_index: original_index,
            display_name,
        });
    }
    
    processed
}

fn extract_friendly_name(full_name: &str, card_id: &str) -> String {
    // Intentar obtener el nombre real desde /proc/asound/cards
    let card_names = get_alsa_card_names();
    
    if let Some(real_name) = card_names.get(card_id) {
        return real_name.clone();
    }
    
    // Si el card_id es descriptivo (no es "Card" genérico), usarlo
    if card_id != "Card" && card_id.len() > 3 && !card_id.chars().all(|c| c.is_numeric()) {
        return beautify_card_name(card_id);
    }
    
    // Si es "Card" genérico, poner un nombre descriptivo
    if card_id == "Card" {
        return "Dispositivo de Audio USB".to_string();
    }
    
    // Último recurso: devolver el nombre completo de ALSA
    full_name.to_string()
}

fn get_alsa_card_names() -> HashMap<String, String> {
    let mut card_map = HashMap::new();
    
    // Leer /proc/asound/cards
    if let Ok(content) = std::fs::read_to_string("/proc/asound/cards") {
        for line in content.lines() {
            // Buscar líneas que contienen el ID de la tarjeta (tienen corchetes)
            if let Some(idx) = line.find('[') {
                if let Some(end_idx) = line.find(']') {
                    let card_id = line[idx + 1..end_idx].trim().to_string();
                    
                    // El nombre descriptivo está después de " - "
                    if let Some(name_start) = line.find(" - ") {
                        let full_desc = &line[name_start + 3..];
                        let friendly_name = full_desc.trim().to_string();
                        card_map.insert(card_id, friendly_name);
                    }
                }
            }
        }
    }
    
    card_map
}

fn beautify_card_name(name: &str) -> String {
    // Reemplazar guiones bajos con espacios
    name.replace('_', " ")
}

fn is_alsa_plugin(name: &str) -> bool {
    name.starts_with("default") ||
    name.starts_with("sysdefault") ||
    name.starts_with("pulse") ||
    name.starts_with("dmix") ||
    name.starts_with("dsnoop") ||
    name.starts_with("upmix") ||
    name.starts_with("vdownmix") ||
    name.starts_with("samplerate") ||
    name.starts_with("speexrate")
}

fn extract_card_id(name: &str) -> String {
    if let Some(start) = name.find("CARD=") {
        let after = &name[start + 5..];
        if let Some(end) = after.find(',').or_else(|| after.find(']')) {
            return after[..end].to_string();
        }
        return after.to_string();
    }
    
    if name.starts_with("hw:") {
        if let Some(comma) = name.find(',') {
            return name[3..comma].to_string();
        }
    }
    
    String::new()
}