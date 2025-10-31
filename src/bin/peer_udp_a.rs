use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;
use std::net::UdpSocket;

fn main() {
    println!("Starting Peer A - bidirectional video streaming");
    
    // Port allocation:
    // Peer A: RTP=8080, RTCP=8081
    // Peer B: RTP=8082, RTCP=8083
    
    // Define SSRCs for this peer
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Bind sockets once for Peer A
    let rtp_socket = UdpSocket::bind("192.168.10.108:8080")
        .expect("Failed to bind RTP socket");
    let rtcp_socket = UdpSocket::bind("192.168.10.108:8081")
        .expect("Failed to bind RTCP socket");
    
    // Clone sockets for use in sender thread
    let rtp_socket_sender = rtp_socket.try_clone()
        .expect("Failed to clone RTP socket for sender");
    let rtcp_socket_sender = rtcp_socket.try_clone()
        .expect("Failed to clone RTCP socket for sender");
    
    println!("[PEER A] Sockets bound - RTP: 8080, RTCP: 8081");
    
    // Sending thread: Uses A's RTP (8080) and RTCP (8081) ports
    // Sends RTP to B's RTP port (8082), receives PLI on A's RTCP port (8081)
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            rtp_socket_sender,           // local RTP socket
            rtcp_socket_sender,          // local RTCP socket
            "192.168.10.91:8082",       // receiver RTP address (B's RTP)
            "192.168.10.91:8083",       // receiver RTCP address (B's RTCP)
            ssrc_a,                      // our SSRC
            ssrc_b,                      // receiver's SSRC
        );
    });
    
    // Re-define SSRCs for the main thread (since they were moved)
    let ssrc_a: u32 = 0x12345678;
    let ssrc_b: u32 = 0x87654321;
    
    // Receiving thread: Uses A's RTP (8080) and RTCP (8081) ports
    // Receives RTP from B's RTP port (8082), sends PLI to B's RTCP port (8083)
    main_thread_receiver(
        rtp_socket,                      // local RTP socket
        rtcp_socket,                     // local RTCP socket
        "192.168.10.91:8082",           // sender RTP address (B's RTP)
        "192.168.10.91:8083",           // sender RTCP address (B's RTCP - where PLI goes)
        ssrc_b,                          // sender's SSRC
        ssrc_a,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}