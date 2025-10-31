use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer B - bidirectional video streaming");
    
    // Define SSRCs for this peer (must match Peer A's definitions)
    let ssrc_a: u32 = 0x12345678; // SSRC for Peer A's stream
    let ssrc_b: u32 = 0x87654321; // SSRC for Peer B's stream
    
    // Sending thread: Send from port 8083 to peer A at 8084
    // RTCP listening on 8088 (receives PLI from A's receiver on 8085)
    let sender_handle = thread::spawn(move || {
        main_thread_sender(
            "192.168.10.91:8083",       // local RTP address
            "192.168.10.91:8088",       // local RTCP address (where B listens for PLI)
            "192.168.10.108:8084",      // receiver RTP address (A's receiver RTP)
            "192.168.10.108:8085",      // receiver RTCP address (A's receiver RTCP - unused by sender)
            ssrc_b,                      // our SSRC
            ssrc_a,                      // receiver's SSRC
        );
    });
    
    // Re-define SSRCs for the main thread (since they were moved)
    let ssrc_a: u32 = 0x12345678;
    let ssrc_b: u32 = 0x87654321;
    
    // Receiving thread: Receive on port 8082, RTCP on 8086, peer A sends from 8081
    // Send PLI to A's sender RTCP port (8087)
    main_thread_receiver(
        "192.168.10.91:8082",           // local RTP address
        "192.168.10.91:8086",           // local RTCP address (where B sends RTCP from)
        "192.168.10.108:8081",          // sender RTP address (A's sender RTP)
        "192.168.10.108:8087",          // sender RTCP address (A's sender RTCP - where PLI goes)
        ssrc_a,                          // sender's SSRC
        ssrc_b,                          // our SSRC
    );
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}