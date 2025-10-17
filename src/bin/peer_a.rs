use roomrtc::ice::agent::IceAgent;
use roomrtc::peer::errors::PeerError;
use roomrtc::peer::identity::Identity;
use roomrtc::peer::peer::Peer;
use roomrtc::peer::signaling::Signaling;
use roomrtc::peer::transport::TcpTransport;
use std::net::TcpStream;

fn main() -> Result<(), PeerError> {
    let identity = Identity::new("peer_a", "Peer A", None, Some("127.0.0.1:9000"));
    let signaling = Signaling::new();
    let mut peer: Peer<TcpTransport> = Peer::new(identity, signaling);

    let stream = TcpStream::connect("127.0.0.1:9000")
        .map_err(|_| PeerError::ConnectionError("No se pudo conectar al servidor".into()))?;
    let transport = TcpTransport::new(stream);
    peer.connect_server(transport)?;

    let mut agent: IceAgent = peer.start_videocall()?;

    let transports = peer.receive_answer_and_connect(&mut agent)?;

    for t in transports {
        println!("{}", t); 
    }

    Ok(())
}
