use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer A - bidirectional video streaming");
    
    // Port allocation:
    // Peer A: RTP=8080, RTCP=8081
    // Peer B: RTP=8082, RTCP=8083
    
    // Define SSRCs for this peer
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Sending thread: Uses A's RTP (8080) and RTCP (8081) ports
    // Sends RTP to B's RTP port (8082), receives PLI on A's RTCP port (8081)
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            "192.168.10.108:8080",      // local RTP address (A's RTP)
            "192.168.10.108:8081",      // local RTCP address (A's RTCP - listens for PLI)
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
        "192.168.10.108:8080",          // local RTP address (A's RTP - receives from B)
        "192.168.10.108:8081",          // local RTCP address (A's RTCP - sends PLI to B)
        "192.168.10.91:8082",           // sender RTP address (B's RTP)
        "192.168.10.91:8083",           // sender RTCP address (B's RTCP - where PLI goes)
        ssrc_b,                          // sender's SSRC
        ssrc_a,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}