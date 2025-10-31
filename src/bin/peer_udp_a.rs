use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer A - bidirectional video streaming");
    
    // Define SSRCs for this peer
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Sending thread: Send from port 8081 to peer B at 8082
    // RTCP listening on 8087
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            "192.168.10.108:8081",      // local RTP address
            "192.168.10.108:8087",      // local RTCP address
            "192.168.10.91:8082",       // receiver RTP address
            "192.168.10.91:8086",       // receiver RTCP address
            ssrc_a,                      // our SSRC
            ssrc_b,                      // receiver's SSRC
        );
    });
    
    // Re-define SSRCs for the main thread (since they were moved)
    let ssrc_a: u32 = 0x12345678;
    let ssrc_b: u32 = 0x87654321;
    
    // Receiving thread: Receive on port 8084, RTCP on 8085, peer B sends from 8083
    main_thread_receiver(
        "192.168.10.108:8084",          // local RTP address
        "192.168.10.108:8085",          // local RTCP address
        "192.168.10.91:8083",           // sender RTP address
        "192.168.10.91:8088",           // sender RTCP address
        ssrc_b,                          // sender's SSRC
        ssrc_a,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}