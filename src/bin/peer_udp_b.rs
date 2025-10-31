use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use roomrtc::ice::{IceTransport, Component};
use std::thread;
use std::net::UdpSocket;

fn main() {
    println!("Starting Peer B - bidirectional video streaming");
    
    // Port allocation:
    // Peer A: RTP=8080, RTCP=8081
    // Peer B: RTP=8082, RTCP=8083
    
    // Define SSRCs for this peer (must match Peer A's definitions)
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Bind sockets once for Peer B
    let rtp_socket = UdpSocket::bind("192.168.10.91:8082")
        .expect("Failed to bind RTP socket");
    let rtcp_socket = UdpSocket::bind("192.168.10.91:8083")
        .expect("Failed to bind RTCP socket");
    
    println!("[PEER B] Sockets bound - RTP: 8082, RTCP: 8083");
    
    // Create IceTransport structures for sending
    let rtp_transport_send = IceTransport::new(
        rtp_socket.try_clone().expect("Failed to clone RTP socket"),
        Component::RTP,
        "192.168.10.108:8080".parse().expect("Invalid remote RTP address"),
    );
    
    let rtcp_transport_send = IceTransport::new(
        rtcp_socket.try_clone().expect("Failed to clone RTCP socket"),
        Component::RTCP,
        "192.168.10.108:8081".parse().expect("Invalid remote RTCP address"),
    );
    
    // Create IceTransport structures for receiving
    let rtp_transport_recv = IceTransport::new(
        rtp_socket,
        Component::RTP,
        "192.168.10.108:8080".parse().expect("Invalid remote RTP address"),
    );
    
    let rtcp_transport_recv = IceTransport::new(
        rtcp_socket,
        Component::RTCP,
        "192.168.10.108:8081".parse().expect("Invalid remote RTCP address"),
    );
    
    // Sending thread
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            rtp_transport_send,
            rtcp_transport_send,
            ssrc_b,
            ssrc_a,
        );
    });
    
    // Re-define SSRCs for the main thread (since they were moved)
    let ssrc_a: u32 = 0x12345678;
    let ssrc_b: u32 = 0x87654321;
    
    // Receiving thread runs on main thread
    main_thread_receiver(
        rtp_transport_recv,
        rtcp_transport_recv,
        ssrc_a,
        ssrc_b,
    );
    
    // Wait for sender thread (receiver runs on main)
    sender_handle.join().ok();
}