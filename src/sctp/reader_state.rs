#[derive(Debug)]
pub enum SendState {
    Opening,            // pedí open_stream
    WaitingDcepAck,     // mandé DCEP
    WaitingAccept,      // mandé metadata
    Sending,            // file_reader_thread activo
    Cancelled,
}