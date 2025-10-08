use crate::sdp::errors::ErrorSDP;
use crate::sdp::sdp::{MediaDescription, SessionDescription};
use std::collections::HashMap;

/// Parsea una línea de texto SDP y la divide en clave=valor.
pub fn parsear_linea(linea: &str) -> Result<(&str, &str), ErrorSDP> {
    let mut partes = linea.splitn(2, '=');
    let clave = partes.next().ok_or_else(|| {
        ErrorSDP::FormatoInvalido(format!("Línea malformada: falta clave en '{}'", linea))
    })?;
    let valor = partes.next().ok_or_else(|| {
        ErrorSDP::FormatoInvalido(format!("Línea malformada: falta valor en '{}'", linea))
    })?;
    Ok((clave, valor))
}

/// Parsea la línea 'o=' (origen de sesión).
pub fn parsear_linea_origen(
    valor: &str,
    info_sesion: &mut SessionDescription,
) -> Result<(), ErrorSDP> {
    let partes: Vec<&str> = valor.split_whitespace().collect();
    if partes.len() < 3 {
        return Err(ErrorSDP::EstructuraInvalida(format!(
            "Línea 'o=' debe tener al menos 3 campos: {}",
            valor
        )));
    }

    info_sesion.session_id = partes[1].to_string();
    info_sesion.session_version = partes[2]
        .parse::<u32>()
        .map_err(|_| ErrorSDP::NumeroInvalido(format!("Versión inválida: {}", partes[2])))?;
    Ok(())
}

/// Parsea una línea 'm=' y sus atributos 'a='.
pub fn parsear_medio(
    valor: &str,
    lineas: &mut std::str::Lines,
) -> Result<MediaDescription, ErrorSDP> {
    let partes_m: Vec<&str> = valor.split_whitespace().collect();
    if partes_m.len() < 4 {
        return Err(ErrorSDP::EstructuraInvalida(format!(
            "Línea 'm=' incompleta: {}",
            valor
        )));
    }

    let media_type = partes_m[0].to_string();
    let puerto = partes_m[1]
        .parse::<u16>()
        .map_err(|_| ErrorSDP::NumeroInvalido(format!("Puerto inválido: {}", partes_m[1])))?;
    let protocolo = partes_m[2].to_string();
    let formatos = partes_m[3].to_string();

    let mut atributos = HashMap::new();
    let mut lineas_temp = lineas.clone();

    while let Some(linea) = lineas_temp.next() {
        if linea.starts_with("m=") {
            break;
        }
        let (clave, valor_attr) = parsear_linea(linea)?;
        if clave == "a" {
            let partes_a: Vec<&str> = valor_attr.splitn(2, ':').collect();
            let clave_final = format!("a={}", partes_a[0]);
            let valor_final = if partes_a.len() >= 2 {
                partes_a[1].to_string()
            } else {
                "".to_string()
            };
            atributos.insert(clave_final, valor_final);
        }
        lineas.next(); // consumir
    }

    Ok(MediaDescription {
        media_type,
        puerto,
        protocolo,
        formatos,
        atributos,
    })
}

/// Valida que el número de descripciones de medios coincida
pub fn validar_numero_medios(
    medios_actual: &[MediaDescription],
    medios_otra: &[MediaDescription],
) -> Result<(), ErrorSDP> {
    if medios_actual.len() != medios_otra.len() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "El número de descripciones de medios no coincide: {} vs {}",
            medios_actual.len(),
            medios_otra.len()
        )));
    }
    Ok(())
}

/// Valida que un par de medias sean compatibles
pub fn validar_media_compatible(
    media_actual: &MediaDescription,
    media_otra: &MediaDescription,
    indice: usize,
) -> Result<(), ErrorSDP> {
    if media_actual.media_type != media_otra.media_type {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Tipo de medio incompatible en la posición {}: '{}' vs '{}'",
            indice, media_actual.media_type, media_otra.media_type
        )));
    }

    if media_actual.protocolo != media_otra.protocolo {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Protocolo incompatible en la posición {}: '{}' vs '{}'",
            indice, media_actual.protocolo, media_otra.protocolo
        )));
    }

    if !tiene_formato_comun(&media_actual.formatos, &media_otra.formatos) {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "No se encontraron formatos comunes para el medio '{}' en la posición {}. Formatos actual: {:?}, Formatos otra: {:?}",
            media_actual.media_type, indice, media_actual.formatos, media_otra.formatos
        )));
    }
    Ok(())
}

/// Revisa si dos cadenas de formatos tienen al menos un formato en común
pub fn tiene_formato_comun(formatos_a: &str, formatos_b: &str) -> bool {
    let a: Vec<&str> = formatos_a.split_whitespace().collect();
    let b: Vec<&str> = formatos_b.split_whitespace().collect();
    a.iter().any(|f| b.contains(f))
}

/// Filtra los formatos que están en común entre la respuesta y la oferta
pub fn filtrar_formatos_comunes<'a>(
    formatos_respuesta: &'a str,
    formatos_oferta: &str,
) -> Vec<&'a str> {
    formatos_respuesta
        .split_whitespace()
        .filter(|f| formatos_oferta.split_whitespace().any(|of| of == *f))
        .collect()
}

/// Filtra los atributos de la respuesta dejando solo los que están en la oferta
pub fn filtrar_atributos_comunes(
    atributos_respuesta: &HashMap<String, String>,
    atributos_oferta: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut atributos_comunes = HashMap::new();
    for key in atributos_oferta.keys() {
        if let Some(valor) = atributos_respuesta.get(key) {
            atributos_comunes.insert(key.clone(), valor.clone());
        }
    }
    atributos_comunes
}

/// Construye una MediaDescription combinando respuesta y oferta
pub fn construir_media(
    media_respuesta: &MediaDescription,
    media_oferta: &MediaDescription,
) -> Result<MediaDescription, ErrorSDP> {
    let formatos_comunes = filtrar_formatos_comunes(&media_respuesta.formatos, &media_oferta.formatos);
    if formatos_comunes.is_empty() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "No hay formatos comunes para medio '{}' en posición",
            media_respuesta.media_type
        )));
    }

    let atributos_comunes = filtrar_atributos_comunes(&media_respuesta.atributos, &media_oferta.atributos);

    Ok(MediaDescription {
        media_type: media_respuesta.media_type.clone(),
        puerto: media_respuesta.puerto,
        protocolo: media_respuesta.protocolo.clone(),
        formatos: formatos_comunes.join(" "),
        atributos: atributos_comunes,
    })
}

/// Genera la SessionDescription final combinando self y la oferta
pub fn generar_sesion_respuesta(
    self_medias: &[MediaDescription],
    oferta_sdp: &SessionDescription,
) -> Result<SessionDescription, ErrorSDP> {
    validar_numero_medios(self_medias, &oferta_sdp.media_descriptions)?;

    let mut media_final = Vec::new();

    for (i, media_respuesta) in self_medias.iter().enumerate() {
        let media_oferta = &oferta_sdp.media_descriptions[i];
        validar_media_compatible(media_respuesta, media_oferta, i)?;
        let nueva_media = construir_media(media_respuesta, media_oferta)?;
        media_final.push(nueva_media);
    }

    Ok(SessionDescription {
        session_id: oferta_sdp.session_id.clone(),
        session_version: oferta_sdp.session_version + 1,
        media_descriptions: media_final,
    })
}

