use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer B - bidirectional video streaming");
    
    // Sending thread: Send from port 8083 to peer A at 8084
    let sender_handle = thread::spawn(|| {
        main_thread_sender("192.168.10.91:8083", "192.168.10.108:8084");
    });
    
    // Receiving thread: Receive on port 8082, control on 8086, peer A sends from 8081
    main_thread_receiver("192.168.10.91:8082", "192.168.10.91:8086", "192.168.10.108:8081");
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}