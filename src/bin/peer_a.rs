use roomrtc::peer::errors::PeerError;
use roomrtc::peer::identity::Identity;
use roomrtc::peer::peer::Peer;
use roomrtc::peer::signaling::Signaling;
use roomrtc::peer::transport::TcpTransport;
use roomrtc::sdp::MediaDescription;
use std::net::TcpStream;
use std::collections::HashMap;

pub fn create_media() -> Vec<MediaDescription> {
    let mut audio_atributos = HashMap::new();
    audio_atributos.insert("a=rtpmap:0".into(), "PCMU/8000".into());
    audio_atributos.insert("a=rtpmap:8".into(), "PCMA/8000".into());

    let audio = MediaDescription {
        media_type: "audio".into(),   
        puerto: 50000,
        protocolo: "RTP/AVP".into(),
        formatos: "0 8".into(),     
        atributos: audio_atributos,
    };

    let mut video_atributos = HashMap::new();
    video_atributos.insert("a=rtpmap:96".into(), "VP8/90000".into());
    video_atributos.insert("a=rtpmap:97".into(), "H264/90000".into());

    let video = MediaDescription {
        media_type: "video".into(),
        puerto: 50002,
        protocolo: "RTP/AVP".into(),
        formatos: "96 97".into(),
        atributos: video_atributos,
    };

    vec![audio, video]
}


fn main() -> Result<(), PeerError> {
    let identity = Identity::new("peer_a", "Peer A", None, Some("127.0.0.1:9000"));

    let signaling = Signaling::new();
    let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

    let stream = TcpStream::connect("127.0.0.1:9000")
        .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;
    let transport = TcpTransport::new(stream);
    peer.connect_server(transport)?;

    let media = create_media();

    peer.start_videocall("12345", media)?;

    peer.receive_answer()?;

    Ok(())
}
