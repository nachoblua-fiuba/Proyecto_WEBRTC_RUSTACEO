use roomrtc::media_capture_n_encoding::videopipeline::{main_thread_sender, main_thread_receiver};
use std::thread;

fn main() {
    println!("Starting Peer A - bidirectional video streaming");
    
    // Sending thread: Send from port 8081 to peer B at 8082
    let sender_handle = thread::spawn(|| {
        main_thread_sender("192.168.10.108:8081", "192.168.10.91:8082");
    });
    
    // Receiving thread: Receive on port 8084, control on 8085, peer B sends from 8083
    main_thread_receiver("192.168.10.108:8084", "192.168.10.108:8085", "192.168.10.91:8083");
    
    
    // Wait for both threads (they run forever)
    sender_handle.join().ok();
}