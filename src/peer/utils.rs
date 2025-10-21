use rand;

use crate::peer::errors::PeerError;
use crate::peer::signaling::Signaling;
use crate::peer::transport::Transport;

use crate::sdp::media_attribute::MediaAttribute;
use crate::sdp::{MediaDescription, SessionDescription};

use crate::ice::agent::IceAgent;
use crate::ice::candidate::Candidate;
use crate::ice::channel::IceChannel;
use crate::ice::errors::IceError;
use crate::ice::ice_transport::IceTransport;

/// Crea un IceAgent para un peer de videollamada.
///
/// # Parámetros
/// - `controlling`: true si el peer será host, false si será joiner
/// - `component_count`: número de componentes (ej. RTP/RTCP = 2)
///
/// # Retorna
/// - `IceAgent` inicializado con candidatos locales y checklists
///
/// # Notas
/// - Se encarga de crear IceChannel interno
/// - No genera aún pares ni ejecuta connectivity checks
pub fn create_ice_agent(controlling: bool, component_count: u8) -> Result<IceAgent, IceError> {
    let channel = IceChannel::new();
    let mut agent = IceAgent::new(controlling, component_count, channel);
    let _local_ids = agent.gather_host_candidates()?;
    Ok(agent)
}

/// Agrega los candidatos remotos de un SDP a un IceAgent.
///
/// # Parámetros
/// - `agent`: IceAgent mutable
/// - `remote_sdp`: SessionDescription del peer remoto
///
/// # Retorna
/// - Vector con los IDs de candidatos agregados
pub fn add_remote_candidates_from_sdp(
    agent: &mut IceAgent,
    remote_sdp: &SessionDescription,
) -> Result<Vec<String>, PeerError> {
    let mut added_ids = Vec::new();

    for media in remote_sdp.media_descriptions() {
        for attr in media.atributos() {
            if let Some(candidate_str) = attr.candidate() {
                let candidate = Candidate::from_sdp(&format!("a={}", candidate_str))
                    .map_err(PeerError::IceError)?;
                let cand_ref = agent.add_remote_candidate(candidate);
                added_ids.push(cand_ref.unique_id());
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
fn add_media_to_sdp(mut sdp: SessionDescription) -> Result<SessionDescription, PeerError> {
    let medias = create_media()?;
    sdp.set_media_descriptions(medias);
    Ok(sdp)
}

/// Agrega la información ICE de un IceAgent a todos los medios del SDP
fn add_ice_to_sdp(mut sdp: SessionDescription, agent: &IceAgent) -> SessionDescription {
    for medio in sdp.media_descriptions_iter_mut() {
        // Inserta ufrag y pwd
        let (ufrag, pwd) = agent.get_ice_ufrag_pwd();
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
) -> Result<String, PeerError> {
    let sdp = create_empty_sdp();

    let sdp = add_media_to_sdp(sdp)?;
    let sdp = add_ice_to_sdp(sdp, agent);

    let offer_text = sdp.to_string();
    signaling.set_local_sdp(sdp);
    Ok(offer_text)
}

pub fn complete_ice_connection<T: Transport>(
    agent: &mut IceAgent,
    signaling: &Signaling<T>,
) -> Result<Vec<IceTransport>, PeerError> {
    let remote_sdp = signaling.get_remote_sdp()?;

    let _added_ids = add_remote_candidates_from_sdp(agent, remote_sdp);
    let transports = run_connectivity_checks(agent).map_err(|e| PeerError::IceError(e))?;

    Ok(transports)
}

pub fn create_media() -> Result<Vec<MediaDescription>, PeerError> {
    let mut medias = Vec::new();

    // --- Audio ---
    let audio_attrs = vec![
        MediaAttribute::RtpMap {
            payload: 0,
            codec: "PCMU/8000".into(),
        },
        MediaAttribute::RtpMap {
            payload: 8,
            codec: "PCMA/8000".into(),
        },
    ];

    let audio = MediaDescription::new(
        "audio".into(),
        50000,
        "RTP/AVP".into(),
        vec![0, 8],
        audio_attrs,
    )?;
    medias.push(audio);

    // --- Video ---
    let video_attrs = vec![
        MediaAttribute::RtpMap {
            payload: 96,
            codec: "VP8/90000".into(),
        },
        MediaAttribute::RtpMap {
            payload: 97,
            codec: "H264/90000".into(),
        },
    ];

    let video = MediaDescription::new(
        "video".into(),
        50002,
        "RTP/AVP".into(),
        vec![96, 97],
        video_attrs,
    )?;
    medias.push(video);

    Ok(medias)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer::errors::PeerError;
    use crate::peer::transport::Transport;

    struct DummyTransport;
    impl Transport for DummyTransport {
        fn send(&mut self, _data: &[u8]) -> Result<(), PeerError> {
            Ok(())
        }
        fn receive(&mut self) -> Result<Vec<u8>, PeerError> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn test_create_empty_sdp() {
        let sdp = create_empty_sdp();
        assert!(!sdp.session_id().is_empty());
        assert_eq!(sdp.session_version(), 0);
        assert_eq!(sdp.media_descriptions().len(), 0);
    }

    #[test]
    fn test_create_media() {
        let medias = create_media().unwrap();
        assert_eq!(medias.len(), 2);

        // Audio
        let audio = &medias[0];
        assert_eq!(audio.media_type(), "audio");
        let audio_attrs: Vec<_> = audio.atributos().collect();
        assert!(
            audio_attrs
                .iter()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 0, .. }))
        );
        assert!(
            audio_attrs
                .iter()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 8, .. }))
        );

        // Video
        let video = &medias[1];
        assert_eq!(video.media_type(), "video");
        let video_attrs: Vec<_> = video.atributos().collect();
        assert!(
            video_attrs
                .iter()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 96, .. }))
        );
        assert!(
            video_attrs
                .iter()
                .any(|a| matches!(a, MediaAttribute::RtpMap { payload: 97, .. }))
        );
    }

    #[test]
    fn test_add_media_to_sdp() {
        let sdp = create_empty_sdp();
        let sdp_with_media = add_media_to_sdp(sdp).unwrap();
        assert_eq!(sdp_with_media.media_descriptions().len(), 2);
    }

    #[test]
    fn test_add_ice_to_sdp() {
        let agent = create_ice_agent(true, 2).unwrap();
        let sdp = create_empty_sdp();
        let sdp_with_media = add_media_to_sdp(sdp).unwrap();
        let sdp_full = add_ice_to_sdp(sdp_with_media, &agent);

        for medio in sdp_full.media_descriptions() {
            let attrs: Vec<_> = medio.atributos().collect();
            assert!(attrs.iter().any(
                |a| matches!(a, MediaAttribute::Generic { key, .. } if key == "ice-ufrag")
                    || matches!(a, MediaAttribute::Generic { key, .. } if key == "ice-pwd")
            ));
            assert!(
                attrs
                    .iter()
                    .any(|a| matches!(a, MediaAttribute::Candidate(_)))
            );
        }
    }

    #[test]
    fn test_generate_offer() {
        let mut signaling: crate::peer::signaling::Signaling<DummyTransport> =
            crate::peer::signaling::Signaling::new();
        let agent = create_ice_agent(true, 2).unwrap();
        let offer_text = generate_offer(&agent, &mut signaling).unwrap();
        assert!(offer_text.contains("v=0"));
        assert!(offer_text.contains("m=audio") || offer_text.contains("m=video"));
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

        let remote_sdp = crate::sdp::SessionDescription::nueva_oferta("123".into(), 0, vec![media]);

        let added_ids = add_remote_candidates_from_sdp(&mut agent, &remote_sdp).unwrap();

        assert_eq!(added_ids.len(), 1);

        // Verificamos que el agente tiene realmente un candidato remoto
        let remote_candidates: Vec<_> = agent.remote_candidates_iter().collect();
        assert_eq!(remote_candidates.len(), 1);
        let c = &remote_candidates[0];
        println!("Candidate SDP: {}", c.to_sdp());

        // Comparamos usando unique_id en lugar de la línea SDP completa
        let expected_candidate = Candidate::from_sdp(
            "a=candidate:1 1 UDP 2122252543 192.168.1.2 5004 typ host"
        ).unwrap();
        assert_eq!(c.unique_id(), expected_candidate.unique_id());
    }
}
