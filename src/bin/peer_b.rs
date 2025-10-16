// src/bin/peer_b.rs

use roomrtc::peer::errors::PeerError;
use roomrtc::peer::identity::Identity;
use roomrtc::peer::peer::Peer;
use roomrtc::peer::signaling::Signaling;
use roomrtc::peer::transport::TcpTransport;
use std::net::TcpStream;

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

fn main() -> Result<(), PeerError> {
    // Dirección local de Peer B
    let addr = "127.0.0.1:9001";

    // Servidor al que se conecta
    let server_addr = "127.0.0.1:9000";

    let mut peer = create_peer(addr)?;

    // Conexión al servidor
    connect_server(&mut peer, server_addr)?;

    peer.view_videocalls()?;
    let calls = peer.receive_calls()?;

    let call_id = &calls[0];
    peer.choice_videocall(call_id)?;
    let transports = peer.join_videocall(call_id)?;
    for t in transports {
        println!("{}", t); 
    }

    Ok(())
}
