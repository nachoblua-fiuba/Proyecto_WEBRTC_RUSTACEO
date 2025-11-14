use crate::signaling_server::event_c::Event;
use crate::protocol::responses::build_error_message;
use crate::protocol::message::Message;

pub trait SendError {
    fn send_error(&self, reason: &str) -> Message;
}

impl SendError for Event {
    fn send_error(&self, reason: &str) -> Message {
        build_error_message(reason)
    }
}