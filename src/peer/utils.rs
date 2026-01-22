use rand::Rng;

use crate::peer::errors::PeerError;
use crate::peer::identity::Identity;
use crate::peer::signaling::Signaling;
use crate::peer::transport::Transport;

use crate::sdp::media_attribute::MediaAttribute;
use crate::sdp::{MediaDescription, SessionDescription};

use crate::ice_stun::agent::IceAgent;
use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::ice_transport::IceTransport;

/// Crea un IceAgent para un peer de videollamada.
pub fn create_ice_agent(controlling: bool, component_count: u8) -> Result<IceAgent, IceError> {
    let mut agent = IceAgent::new(controlling, component_count);
    agent.gather_candidates()?;
    Ok(agent)
}

/// Agrega los candidatos remotos de un SDP a un IceAgent.
pub fn add_remote_candidates_from_sdp(
    agent: &mut IceAgent,
    remote_sdp: &SessionDescription,
) -> Result<Vec<String>, PeerError> {
    let added_ids = Vec::new();
    let credentials = remote_sdp.create_credentials()?;
    agent.set_remote_credentials(credentials);
    for media in remote_sdp.media_descriptions() {
        for attr in media.atributos() {
            if let Some(candidate_str) = attr.candidate() {
                let candidate = Candidate::from_sdp(&format!("a={}", candidate_str))
                    .map_err(PeerError::IceError)?;
                agent.add_remote_candidate(candidate);
            }
        }
    }
    Ok(added_ids)
}

/// Ejecuta los pasos completos de ICE bloqueante para un IceAgent:
/// 1) Crea los CandidatePairs a partir de los candidatos locales y remotos.
/// 2) Ejecuta los connectivity checks.
/// 3) Retorna los IceTransport listos para usar en la videollamada.
pub fn run_connectivity_checks(agent: &mut IceAgent) -> Result<Vec<IceTransport>, IceError> {
    agent.create_pairs()?;
    let transports = agent.start_connectivity_checks()?;
    Ok(transports)
}

fn create_empty_sdp() -> SessionDescription {
    let session_id = rand::random::<u64>().to_string();
    let session_version = 0; // primera oferta
    SessionDescription::nueva_oferta(&session_id, session_version, Vec::new())
}

/// Crea los medios de la oferta y los agrega al SDP
fn add_media_to_sdp(
    mut sdp: SessionDescription,
    identity: &Identity,
) -> Result<SessionDescription, PeerError> {
    let medias = create_media(identity)?;
    sdp.set_media_descriptions(medias);
    Ok(sdp)
}

/// Agrega la información ICE de un IceAgent a todos los medios del SDP
fn add_ice_to_sdp(mut sdp: SessionDescription, agent: &IceAgent) -> SessionDescription {
    for medio in sdp.media_descriptions_iter_mut() {
        // Inserta ufrag y pwd
        let (ufrag, pwd) = agent.get_local_credential();
        medio.insert_attribute("ice-ufrag", ufrag);
        medio.insert_attribute("ice-pwd", pwd);

        // Inserta candidates locales
        for candidate in agent.local_candidates_iter() {
            let line = candidate.to_sdp();
            medio.append_candidate_line(&line);
        }
    }
    sdp
}

/// Genera un offer SDP completo con medios y candidatos ICE
/// - Crea session_id y session_version internamente
/// - Genera los MediaDescription con create_media()
/// - Añade ice_ufrag/ice_pwd del IceAgent
/// - Añade candidatos locales
/// - Guarda el SDP en signaling.local_sdp
/// - Devuelve el string del offer
pub fn generate_offer<T: Transport>(
    agent: &IceAgent,
    signaling: &mut Signaling<T>,
    identity: &Identity,
) -> Result<String, PeerError> {
    let sdp = create_empty_sdp();

    let sdp = add_media_to_sdp(sdp, identity)?;
    let sdp = add_ice_to_sdp(sdp, agent);

    let offer_text = sdp.to_str();
    signaling.set_local_sdp(sdp);
    Ok(offer_text)
}

pub fn complete_ice_connection<T: Transport>(
    agent: &mut IceAgent,
    signaling: &Signaling<T>,
) -> Result<Vec<IceTransport>, PeerError> {
    let remote_sdp = signaling.get_remote_sdp()?;

    let _added_ids = add_remote_candidates_from_sdp(agent, remote_sdp);
    let transports = run_connectivity_checks(agent).map_err(PeerError::IceError)?;

    Ok(transports)
}

fn generar_ssrc() -> u32 {
    let mut rng = rand::rng();
    rng.random::<u32>()
}

pub fn create_media(identity: &Identity) -> Result<Vec<MediaDescription>, PeerError> {
    let mut medias = Vec::new();

    // 1. AUDIO (SSRC Nuevo)
    let audio_ssrc = generar_ssrc(); 
    let audio_attrs = vec![
        MediaAttribute::RtpMap {
            payload: 111, // Dinámico para Opus
            codec: "opus/48000/2".into(),
        },
        MediaAttribute::Ssrc {
            id: audio_ssrc,
            attribute: "cname".into(),
            value: identity.get_id().to_string(),
        },
        // ... otros atributos necesarios
    ];
    
    let audio = MediaDescription::new(
        "audio".into(),
        0,
        "RTP/SAVPF".into(), // IMPORTANTE: SAVPF para SRTP
        vec![111], 
        audio_attrs
    )?;
    medias.push(audio);

    // 2. VIDEO (Existente) 
    // Generar SSRC aleatorio
    let video_ssrc = generar_ssrc();

    // --- Video H264 ---
    let video_attrs = vec![
        // Codec H264
        MediaAttribute::RtpMap {
            payload: 97,
            codec: "H264/90000".into(),
        },
        // SSRC con cname
        MediaAttribute::Ssrc {
            id: video_ssrc,
            attribute: "cname".into(),
            value: identity.get_id().to_string(),
        },
        // SSRC con msid
        MediaAttribute::Ssrc {
            id: video_ssrc,
            attribute: "msid".into(),
            value: "stream-id-track-id".into(),
        },
    ];

    let video = MediaDescription::new(
        "video".into(),
        0, // puerto 0: ICE luego agregará el real
        "RTP/AVP".into(),
        vec![97], // payload H264
        video_attrs,
    )?;
    medias.push(video);

    Ok(medias)
}

pub fn generate_offer_with_identity(
    agent: &IceAgent,
    identity: &Identity,
) -> Result<SessionDescription, PeerError> {
    let session_id = rand::rng().random::<u64>().to_string();
    let session_version = 0;

    let mut sdp = SessionDescription::nueva_oferta(&session_id, session_version, Vec::new());

    // Crear medias
    let medias = create_media(identity)?;
    sdp.set_media_descriptions(medias);

    // Agregar información ICE
    for medio in sdp.media_descriptions_iter_mut() {
        let (ufrag, pwd) = agent.get_local_credential();
        medio.insert_attribute("ice-ufrag", ufrag);
        medio.insert_attribute("ice-pwd", pwd);

        for candidate in agent.local_candidates_iter() {
            let line = candidate.to_sdp();
            medio.append_candidate_line(&line);
        }
    }

    Ok(sdp)
}

/// Completa la conexión ICE usando directamente un SessionDescription
pub fn complete_ice_connection_with_sdp(
    agent: &mut IceAgent,
    remote_sdp: &SessionDescription,
) -> Result<Vec<IceTransport>, PeerError> {
    let _added_ids = add_remote_candidates_from_sdp(agent, remote_sdp)?;
    let transports = run_connectivity_checks(agent)?;
    Ok(transports)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_empty_sdp() {
        let sdp = create_empty_sdp();
        assert!(!sdp.session_id().is_empty());
        assert_eq!(sdp.session_version(), 0);
        assert_eq!(sdp.media_descriptions().len(), 0);
    }

    #[test]
    fn test_add_remote_candidates_from_sdp() {
        let mut agent = create_ice_agent(true, 2).unwrap();

        // SDP remoto con un candidato
        let mut media = crate::sdp::MediaDescription::new(
            "audio".into(),
            50000,
            "RTP/AVP".into(),
            vec![0],
            vec![],
        )
        .unwrap();
        media.append_candidate_line("candidate:1 1 UDP 2122252543 192.168.1.2 5004 typ host");

        let remote_sdp = crate::sdp::SessionDescription::nueva_oferta("123", 0, vec![media]);

        let added_ids = add_remote_candidates_from_sdp(&mut agent, &remote_sdp).unwrap();

        assert_eq!(added_ids.len(), 1);

        // Verificamos que el agente tiene realmente un candidato remoto
        let remote_candidates: Vec<_> = agent.remote_candidates_iter().collect();
        assert_eq!(remote_candidates.len(), 1);
        let c = &remote_candidates[0];

        // Comparamos usando unique_id en lugar de la línea SDP completa
        let expected_candidate =
            Candidate::from_sdp("a=candidate:1 1 UDP 2122252543 192.168.1.2 5004 typ host")
                .unwrap();
        assert_eq!(c.unique_id(), expected_candidate.unique_id());
    }
}
