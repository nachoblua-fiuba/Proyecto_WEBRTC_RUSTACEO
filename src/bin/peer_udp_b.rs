use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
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
    
    // Clone sockets for use in sender thread
    let rtp_socket_sender = rtp_socket.try_clone()
        .expect("Failed to clone RTP socket for sender");
    let rtcp_socket_sender = rtcp_socket.try_clone()
        .expect("Failed to clone RTCP socket for sender");
    
    println!("[PEER B] Sockets bound - RTP: 8082, RTCP: 8083");
    
    // Sending thread: Uses B's RTP (8082) and RTCP (8083) ports
    // Sends RTP to A's RTP port (8080), receives PLI on B's RTCP port (8083)
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            rtp_socket_sender,           // local RTP socket
            rtcp_socket_sender,          // local RTCP socket
            "192.168.10.108:8080",      // receiver RTP address (A's RTP)
            "192.168.10.108:8081",      // receiver RTCP address (A's RTCP)
            ssrc_b,                      // our SSRC
            ssrc_a,                      // receiver's SSRC
        );
    });
    
    // Re-define SSRCs for the main thread (since they were moved)
    let ssrc_a: u32 = 0x12345678;
    let ssrc_b: u32 = 0x87654321;
    
    // Receiving thread: Uses B's RTP (8082) and RTCP (8083) ports
    // Receives RTP from A's RTP port (8080), sends PLI to A's RTCP port (8081)
    main_thread_receiver(
        rtp_socket,                      // local RTP socket
        rtcp_socket,                     // local RTCP socket
        "192.168.10.108:8080",          // sender RTP address (A's RTP)
        "192.168.10.108:8081",          // sender RTCP address (A's RTCP - where PLI goes)
        ssrc_a,                          // sender's SSRC
        ssrc_b,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}