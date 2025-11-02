// src/bin/peer_b.rs

use roomrtc::ice::{self, IceTransport};
use roomrtc::ice::agent::IceAgent;
use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_receiver, main_thread_sender};
use roomrtc::peer::errors::PeerError;
use roomrtc::peer::identity::Identity;
use roomrtc::peer::peer::Peer;
use roomrtc::peer::signaling::Signaling;
use roomrtc::peer::transport::TcpTransport;
use roomrtc::rtp;
use std::net::{TcpStream, UdpSocket};
use std::thread;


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
    let addr = "192.168.10.91:9001";

    // Servidor al que se conecta
    let server_addr = "192.168.10.91:9000";

    let mut peer = create_peer(addr)?;

    // Conexión al servidor
    connect_server(&mut peer, server_addr)?;

    peer.view_videocalls()?;
    let calls = peer.receive_calls()?;

    let call_id = &calls[0];
    peer.choice_videocall(call_id)?;
    let transports = peer.join_videocall(call_id)?;
    let udpsocket_dummy = UdpSocket::bind("0.0.0.0:0").expect("Failed to bind dummy UDP socket");
    let udpsocket_dummy_2 = UdpSocket::bind("0.0.0.0:0").expect("Failed to bind dummy UDP socket");



    let mut rtp_transport: IceTransport = IceTransport::new(udpsocket_dummy_2,ice::Component::RTP,"0.0.0.0:0".parse().unwrap());
    let mut rtcp_transport: IceTransport = IceTransport::new(udpsocket_dummy,ice::Component::RTCP,"0.0.0.0:0".parse().unwrap());
    for t in transports {
        println!("{}", t);
        if *t.component() == roomrtc::ice::Component::RTP {
            rtp_transport = t.clone();
        } else{
            rtcp_transport = t.clone();
        }
    }

    //let ssrc_sender = peer.get_ssrc_sender(); Sender es el local (Peer B en este caso)
    //let ssrc_receiver = peer.get_ssrc_receiver(); Receiver es el remoto (Peer A en este caso)

    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream

    let rtp_transport_clone = rtp_transport.clone();
    let rtcp_transport_clone = rtcp_transport.clone();

    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            rtp_transport_clone,
            rtcp_transport_clone,
            ssrc_b,
            ssrc_a,
        );
    });

    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream

    main_thread_receiver(
        rtp_transport,
        rtcp_transport,
        ssrc_a,
        ssrc_b,
    );

    // Wait for sender thread (receiver runs on main)
    sender_handle.join().ok();


    Ok(())
}
