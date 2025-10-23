use roomrtc::media_capture_n_encoding::videopipeline::main_thread_sender;
fn main() {
    // Bind to local port 8081, send to receiver at 127.0.0.1:8082
    main_thread_sender("127.0.0.1:8081", "127.0.0.1:8082");
}
