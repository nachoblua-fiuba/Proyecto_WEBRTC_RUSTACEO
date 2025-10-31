use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer B - bidirectional video streaming");
    
    // Port allocation:
    // Peer A: RTP=8080, RTCP=8081
    // Peer B: RTP=8082, RTCP=8083
    
    // Define SSRCs for this peer (must match Peer A's definitions)
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Sending thread: Uses B's RTP (8082) and RTCP (8083) ports
    // Sends RTP to A's RTP port (8080), receives PLI on B's RTCP port (8083)
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            "192.168.10.91:8082",       // local RTP address (B's RTP)
            "192.168.10.91:8083",       // local RTCP address (B's RTCP - listens for PLI)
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
        "192.168.10.91:8082",           // local RTP address (B's RTP - receives from A)
        "192.168.10.91:8083",           // local RTCP address (B's RTCP - sends PLI to A)
        "192.168.10.108:8080",          // sender RTP address (A's RTP)
        "192.168.10.108:8081",          // sender RTCP address (A's RTCP - where PLI goes)
        ssrc_a,                          // sender's SSRC
        ssrc_b,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}