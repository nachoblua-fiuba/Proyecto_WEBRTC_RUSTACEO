use roomrtc::media_capture_n_encoding::videopipeline::main_thread_receiver;
fn main() {
    // Receive on port 8082, control socket on 8083, sender is at 127.0.0.1:8081
    main_thread_receiver("127.0.0.1:8082", "127.0.0.1:8083", "127.0.0.1:8081");
}