// src/bin/peer_b.rs

use roomrtc::peer::errors::PeerError;
use roomrtc::peer::identity::Identity;
use roomrtc::peer::peer::Peer;
use roomrtc::peer::signaling::Signaling;
use roomrtc::peer::transport::TcpTransport;
use std::net::TcpStream;
use roomrtc::sdp::MediaDescription;
use std::collections::HashMap;

pub fn create_media() -> Vec<MediaDescription> {
    let mut audio_atributos = HashMap::new();
    // Mantener al menos PCMU/PCMA para compatibilidad
    audio_atributos.insert("a=rtpmap:0".into(), "PCMU/8000".into());
    audio_atributos.insert("a=rtpmap:8".into(), "PCMA/8000".into());
    audio_atributos.insert("a=rtpmap:101".into(), "telephone-event/8000".into());

    let audio = MediaDescription {
        media_type: "audio".into(),   
        puerto: 50010,
        protocolo: "RTP/AVP".into(),
        formatos: "0 8 101".into(),     
        atributos: audio_atributos,
    };

    let mut video_atributos = HashMap::new();
    // Mantener VP8/H264 para compatibilidad
    video_atributos.insert("a=rtpmap:96".into(), "VP8/90000".into());
    video_atributos.insert("a=rtpmap:97".into(), "H264/90000".into());
    video_atributos.insert("a=rtpmap:99".into(), "H265/90000".into());

    let video = MediaDescription {
        media_type: "video".into(),
        puerto: 50012,
        protocolo: "RTP/AVP".into(),
        formatos: "96 97 99".into(),
        atributos: video_atributos,
    };

    vec![audio, video]
}

fn create_peer(addr: &str) -> Result<Peer<TcpTransport>, PeerError> {
    let identity = Identity::new("peer_b", "Peer B", None, Some(addr));
    let signaling = Signaling::new();
    Ok(Peer::new(identity, signaling))
}

fn connect_server(peer: &mut Peer<TcpTransport>, server_addr: &str) -> Result<(), PeerError> {
    let stream = TcpStream::connect(server_addr)
        .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;

    let transport = TcpTransport::new(stream);
    peer.connect_server(transport)?;
    Ok(())
}

fn request_and_receive_calls(peer: &mut Peer<TcpTransport>) -> Result<Vec<String>, PeerError> {
    peer.view_videocalls()?;
    let calls = peer.receive_calls()?;
    if calls.is_empty() {
        return Err(PeerError::SignalingError(
            "No hay llamadas disponibles".into(),
        ));
    }
    Ok(calls)
}

fn receive_offer(peer: &mut Peer<TcpTransport>, call_id: &str) -> Result<String, PeerError> {
    peer.choice_videocall(call_id)?;
    let offer_sdp = peer.receive_remote_sdp()?;
    Ok(offer_sdp)
}

fn join_call(peer: &mut Peer<TcpTransport>, call_id: &str) -> Result<(), PeerError> {
    peer.join_videocall(call_id)?;
    Ok(())
}

fn main() -> Result<(), PeerError> {
    // Dirección local de Peer B
    let addr = "127.0.0.1:9001";

    // Servidor al que se conecta
    let server_addr = "127.0.0.1:9000";

    let mut peer = create_peer(addr)?;

    // Conexión al servidor
    connect_server(&mut peer, server_addr)?;

    //Genera su sdp local
    let media = create_media(); 
    peer.set_local_sdp("peer_b", 1, media)?;

    // Obtener lista de videollamadas disponibles
    let calls = request_and_receive_calls(&mut peer)?;
    let call_id = &calls[0]; // Elegimos la primera llamada disponible

    // Recibir la offer de Peer A
    let _ = receive_offer(&mut peer, call_id)?;

    // Unirse a la videollamada generando la answer
    join_call(&mut peer, call_id)?;

    println!("Peer B se ha unido a la videollamada con éxito.");

    Ok(())
}
