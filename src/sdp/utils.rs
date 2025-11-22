use crate::sdp::errors::ErrorSDP;
use crate::sdp::media_attribute::MediaAttribute;
use crate::sdp::media_description::MediaDescription;
use crate::sdp::session_description::SessionDescription;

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

/// Parsea la línea o= origen de sesión.
pub fn parsear_linea_origen(
    valor: &str,
    info_sesion: &mut SessionDescription,
) -> Result<(), ErrorSDP> {
    let mut it = valor.split_whitespace();

    let _username = it
        .next()
        .ok_or_else(|| ErrorSDP::EstructuraInvalida(format!("Línea 'o=' incompleta: {}", valor)))?;

    let session_id = it.next().ok_or_else(|| {
        ErrorSDP::EstructuraInvalida(format!("Falta session_id en línea 'o=': {}", valor))
    })?;

    let session_version = it.next().ok_or_else(|| {
        ErrorSDP::EstructuraInvalida(format!("Falta session_version en línea 'o=': {}", valor))
    })?;

    info_sesion.set_session_id(session_id.to_string());
    info_sesion.set_session_version(session_version.parse::<u32>()?);

    Ok(())
}

/// Parsea una línea m= y sus atributos asociados a=
pub fn parsear_medio(
    valor: &str,
    lineas: &mut std::iter::Peekable<std::str::Lines>,
) -> Result<MediaDescription, ErrorSDP> {
    let (media_type, puerto, protocolo, formatos) = parsear_cabecera_m(valor)?;
    let atributos = parsear_atributos_medio(lineas)?;

    MediaDescription::new(media_type, puerto, protocolo, formatos, atributos)
}

/// Parsea la línea principal m= media
fn parsear_cabecera_m(valor: &str) -> Result<(String, u16, String, Vec<u8>), ErrorSDP> {
    let partes: Vec<&str> = valor.split_whitespace().collect();
    if partes.len() < 4 {
        return Err(ErrorSDP::EstructuraInvalida(format!(
            "Línea 'm=' incompleta: {}",
            valor
        )));
    }
    let media_type = partes[0].to_string();
    let puerto = partes[1]
        .parse::<u16>()
        .map_err(|_| ErrorSDP::NumeroInvalido(format!("Puerto inválido: {}", partes[1])))?;
    let protocolo = partes[2].to_string();

    let mut formatos = Vec::new();
    for f in &partes[3..] {
        if let Ok(num) = f.parse::<u8>() {
            formatos.push(num);
        } else {
            return Err(ErrorSDP::NumeroInvalido(format!("Formato inválido: {}", f)));
        }
    }
    Ok((media_type, puerto, protocolo, formatos))
}

/// Parsea todas las líneas a= hasta encontrar otra m= o el fin.
fn parsear_atributos_medio(
    lineas: &mut std::iter::Peekable<std::str::Lines<'_>>,
) -> Result<Vec<MediaAttribute>, ErrorSDP> {
    let mut atributos = Vec::new();

    while let Some(&linea) = lineas.peek() {
        let linea = linea.trim();
        if linea.is_empty() {
            lineas.next();
            continue;
        }
        if linea.starts_with("m=") {
            break;
        }
        lineas.next();
        let (clave, valor_attr) = parsear_linea(linea)?;
        if clave != "a" {
            continue;
        }
        let attr = parsear_atributo(valor_attr)?;
        atributos.push(attr);
    }

    Ok(atributos)
}

/// Parsea una sola línea a= y la convierte en un MediaAttribute
fn parsear_atributo(valor_attr: &str) -> Result<MediaAttribute, ErrorSDP> {
    if valor_attr.starts_with("rtpmap:") {
        return parsear_rtpmap(valor_attr);
    }

    if valor_attr.starts_with("fmtp:") {
        return parsear_fmtp(valor_attr);
    }

    if valor_attr.starts_with("candidate:") {
        return Ok(MediaAttribute::Candidate(valor_attr.to_string()));
    }

    if es_direccion(valor_attr) {
        return Ok(MediaAttribute::Direction(valor_attr.to_string()));
    }

    if valor_attr.starts_with("ssrc:") {
        return parsear_ssrc(valor_attr);
    }

    Ok(parsear_generico(valor_attr))
}

fn parsear_ssrc(valor_attr: &str) -> Result<MediaAttribute, ErrorSDP> {
    let resto = valor_attr.strip_prefix("ssrc:").ok_or_else(|| {
        ErrorSDP::EstructuraInvalida(format!("Falta prefijo 'ssrc:' en '{}'", valor_attr))
    })?;

    let (id, resto_atrib) = parse_id(resto)?;

    let (attribute, value) = parse_attr_ssrc(resto_atrib)?;

    Ok(MediaAttribute::Ssrc {
        id,
        attribute,
        value,
    })
}

fn parse_id(resto: &str) -> Result<(u32, &str), ErrorSDP> {
    let mut partes = resto.splitn(2, ' ');
    let id_str = partes
        .next()
        .ok_or_else(|| ErrorSDP::EstructuraInvalida("SSRC sin ID".into()))?;
    let resto_atrib = partes
        .next()
        .ok_or_else(|| ErrorSDP::EstructuraInvalida("SSRC sin atributo".into()))?;

    let id = id_str
        .parse::<u32>()
        .map_err(|_| ErrorSDP::NumeroInvalido(format!("ID SSRC inválido: {}", id_str)))?;

    Ok((id, resto_atrib))
}

fn parse_attr_ssrc(input: &str) -> Result<(String, String), ErrorSDP> {
    let mut kv = input.splitn(2, ':');
    let atributo = kv
        .next()
        .ok_or_else(|| {
            ErrorSDP::EstructuraInvalida(format!("Atributo SSRC mal formado: {}", input))
        })?
        .trim()
        .to_string();

    let valor = parse_value_ssrc(kv.next());

    Ok((atributo, valor))
}

fn parse_value_ssrc(valor_opt: Option<&str>) -> String {
    match valor_opt {
        Some(v) => v.trim().to_string(),
        None => String::new(),
    }
}

/// Parsea una línea a=rtpmap y devuelve MediaAttribute::RtpMap
fn parsear_rtpmap(valor_attr: &str) -> Result<MediaAttribute, ErrorSDP> {
    let partes: Vec<&str> = valor_attr["rtpmap:".len()..].split_whitespace().collect();
    if partes.len() == 2
        && let Ok(payload) = partes[0].parse::<u8>()
    {
        return Ok(MediaAttribute::RtpMap {
            payload,
            codec: partes[1].to_string(),
        });
    }
    Err(ErrorSDP::EstructuraInvalida(format!(
        "Línea 'a=rtpmap' inválida: {}",
        valor_attr
    )))
}

/// Parsea una línea a=fmtp y devuelve MediaAttribute::Fmtp
fn parsear_fmtp(valor_attr: &str) -> Result<MediaAttribute, ErrorSDP> {
    let partes: Vec<&str> = valor_attr["fmtp:".len()..].splitn(2, ' ').collect();
    if partes.len() == 2
        && let Ok(payload) = partes[0].parse::<u8>()
    {
        return Ok(MediaAttribute::Fmtp {
            payload,
            params: partes[1].to_string(),
        });
    }
    Err(ErrorSDP::EstructuraInvalida(format!(
        "Línea 'a=fmtp' inválida: {}",
        valor_attr
    )))
}

/// Determina si el atributo representa una dirección (sendrecv, sendonly, etc.)
fn es_direccion(valor_attr: &str) -> bool {
    matches!(
        valor_attr,
        "sendrecv" | "sendonly" | "recvonly" | "inactive"
    )
}

/// Parsea un atributo genérico a=clave:valor o a=clave
fn parsear_generico(valor_attr: &str) -> MediaAttribute {
    let partes: Vec<&str> = valor_attr.splitn(2, ':').collect();
    let key = partes[0].to_string();
    let value = if partes.len() == 2 {
        partes[1].to_string()
    } else {
        "".to_string()
    };
    MediaAttribute::Generic { key, value }
}

/// Valida que el número de descripciones de medios coincida
pub fn validar_numero_medios(
    medios_actual: &[MediaDescription],
    medios_otra: &[MediaDescription],
) -> Result<(), ErrorSDP> {
    if medios_actual.len() != medios_otra.len() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Número de medios incompatible: {} vs {}",
            medios_actual.len(),
            medios_otra.len()
        )));
    }
    Ok(())
}

/// Valida que dos medias sean compatibles
pub fn validar_media_compatible(
    medio_actual: &MediaDescription,
    medio_otra: &MediaDescription,
    indice: usize,
) -> Result<(), ErrorSDP> {
    validar_tipo_medio(medio_actual, medio_otra, indice)?;
    validar_protocolo(medio_actual, medio_otra, indice)?;
    validar_formatos_comunes(medio_actual, medio_otra, indice)?;
    Ok(())
}

/// Valida que el tipo de medio coincida
fn validar_tipo_medio(
    medio_actual: &MediaDescription,
    medio_otra: &MediaDescription,
    indice: usize,
) -> Result<(), ErrorSDP> {
    if medio_actual.media_type() != medio_otra.media_type() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Medio {}: tipos incompatibles ({} vs {})",
            indice,
            medio_actual.media_type(),
            medio_otra.media_type()
        )));
    }
    Ok(())
}

/// Valida que el protocolo coincida
fn validar_protocolo(
    medio_actual: &MediaDescription,
    medio_otra: &MediaDescription,
    indice: usize,
) -> Result<(), ErrorSDP> {
    if medio_actual.protocolo() != medio_otra.protocolo() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Medio {}: protocolos incompatibles ({} vs {})",
            indice,
            medio_actual.protocolo(),
            medio_otra.protocolo()
        )));
    }
    Ok(())
}

/// Valida que haya al menos un formato en común
fn validar_formatos_comunes(
    medio_actual: &MediaDescription,
    medio_otra: &MediaDescription,
    indice: usize,
) -> Result<(), ErrorSDP> {
    let hay_comun = medio_actual
        .formatos()
        .iter()
        .any(|f| medio_otra.formatos().contains(f));

    if !hay_comun {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Medio {}: no hay formatos comunes",
            indice
        )));
    }

    Ok(())
}

pub fn generar_sesion_respuesta(
    medios_locales: &[MediaDescription],
    oferta_sdp: &SessionDescription,
) -> Result<SessionDescription, ErrorSDP> {
    validar_numero_medios(medios_locales, oferta_sdp.media_descriptions())?;

    let respuesta_medias: Vec<MediaDescription> = medios_locales
        .iter()
        .zip(oferta_sdp.media_descriptions())
        .enumerate()
        .map(|(i, (local, remote))| generar_media_respuesta(local, remote, i))
        .collect::<Result<_, _>>()?;

    Ok(SessionDescription::nueva_oferta(
        oferta_sdp.session_id(),
        oferta_sdp.session_version(),
        respuesta_medias,
    ))
}

// Genera un MediaDescription para la respuesta
fn generar_media_respuesta(
    local: &MediaDescription,
    remote: &MediaDescription,
    indice: usize,
) -> Result<MediaDescription, ErrorSDP> {
    let formatos_comunes = formatos_negociables(local, remote, indice)?;

    let mut atributos = Vec::new();
    atributos.extend(atributos_payload_comunes(local, &formatos_comunes));
    atributos.extend(atributos_locales(local));
    atributos.extend(atributos_offer(remote));
    atributos.extend(atributos_ssrc(local));

    MediaDescription::new(
        local.media_type().to_string(),
        local.puerto(),
        local.protocolo().to_string(),
        formatos_comunes,
        atributos,
    )
}

// Formatos que son negociables (en común)
fn formatos_negociables(
    local: &MediaDescription,
    remote: &MediaDescription,
    indice: usize,
) -> Result<Vec<u8>, ErrorSDP> {
    let formatos_comunes: Vec<u8> = local
        .formatos()
        .iter()
        .filter(|f| remote.formatos().contains(f))
        .copied()
        .collect();

    if formatos_comunes.is_empty() {
        return Err(ErrorSDP::Incompatibilidad(format!(
            "Medio {}: no hay formatos comunes",
            indice
        )));
    }

    Ok(formatos_comunes)
}

// Atributos dependientes de payload negociable
fn atributos_payload_comunes(
    medio_local: &MediaDescription,
    formatos_comunes: &[u8],
) -> Vec<MediaAttribute> {
    let atributos_comunes: Vec<MediaAttribute> = medio_local
        .atributos()
        .filter_map(|attr| match attr {
            MediaAttribute::RtpMap { payload, codec } if formatos_comunes.contains(payload) => {
                Some(MediaAttribute::RtpMap {
                    payload: *payload,
                    codec: codec.clone(),
                })
            }
            MediaAttribute::Fmtp { payload, params } if formatos_comunes.contains(payload) => {
                Some(MediaAttribute::Fmtp {
                    payload: *payload,
                    params: params.clone(),
                })
            }
            _ => None,
        })
        .collect();
    atributos_comunes
}

// Atributos locales que no dependen de la oferta
fn atributos_locales(medio_local: &MediaDescription) -> Vec<MediaAttribute> {
    let attrs_locales: Vec<MediaAttribute> = medio_local
        .atributos()
        .filter_map(|attr| match attr {
            MediaAttribute::Candidate(c) => Some(MediaAttribute::Candidate(c.to_string())),
            MediaAttribute::Direction(d) => Some(MediaAttribute::Direction(d.to_string())),
            _ => None,
        })
        .collect();
    attrs_locales
}

// Atributos de la oferta que deben mantenerse (Generic)
fn atributos_offer(medio_offer: &MediaDescription) -> Vec<MediaAttribute> {
    let attrs_oferta: Vec<MediaAttribute> = medio_offer
        .atributos()
        .filter_map(|attr| match attr {
            MediaAttribute::Generic { key, value } => Some(MediaAttribute::Generic {
                key: key.to_string(),
                value: value.to_string(),
            }),
            _ => None,
        })
        .collect();
    attrs_oferta
}

fn atributos_ssrc(medio_local: &MediaDescription) -> Vec<MediaAttribute> {
    medio_local
        .atributos()
        .filter_map(|attr| match attr {
            MediaAttribute::Ssrc {
                id,
                attribute,
                value,
            } => Some(MediaAttribute::Ssrc {
                id: *id,
                attribute: attribute.clone(),
                value: value.clone(),
            }),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sdp::media_attribute::MediaAttribute;
    use crate::sdp::media_description::MediaDescription;
    use crate::sdp::session_description::SessionDescription;

    #[test]
    fn test_generar_sesion_respuesta() {
        // Medios locales Peer B
        let medio_local = MediaDescription::new(
            "audio".to_string(),
            50010,
            "RTP/AVP".to_string(),
            vec![0, 8, 101],
            vec![
                MediaAttribute::Ssrc {
                    id: 87654321,
                    attribute: "cname".into(),
                    value: "peerB".into(),
                },
                MediaAttribute::RtpMap {
                    payload: 0,
                    codec: "PCMU/8000".into(),
                },
            ],
        )
        .unwrap();

        // Oferta SDP Peer A
        let medio_oferta = MediaDescription::new(
            "audio".to_string(),
            50000,
            "RTP/AVP".to_string(),
            vec![0, 8, 101],
            vec![
                MediaAttribute::Ssrc {
                    id: 12345678,
                    attribute: "cname".into(),
                    value: "peerA".into(),
                },
                MediaAttribute::RtpMap {
                    payload: 0,
                    codec: "PCMU/8000".into(),
                },
            ],
        )
        .unwrap();

        let oferta = SessionDescription::nueva_oferta("1", 1, vec![medio_oferta]);

        let respuesta = generar_sesion_respuesta(&[medio_local], &oferta).unwrap();

        let ssrcs: Vec<_> = respuesta.media_descriptions()[0]
            .atributos()
            .filter_map(|a| {
                if let MediaAttribute::Ssrc { id, attribute, .. } = a {
                    Some((*id, attribute.clone()))
                } else {
                    None
                }
            })
            .collect();

        // Solo debe contener los SSRCs de Peer B
        assert!(
            ssrcs
                .iter()
                .any(|(id, attr)| *id == 87654321 && attr == "cname")
        );
        assert!(!ssrcs.iter().any(|(id, _)| *id == 12345678)); // Peer A SSRC NO debe aparecer
    }
}
