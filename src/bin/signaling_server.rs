use roomrtc::protocol::io::read_until_delimiter;
use roomrtc::protocol::peer_server::decode_message;
use roomrtc::signaling_mock::server::SignalingServer;
use std::io::{BufReader, Error as IoError};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

fn main() {
    roomrtc::signaling_server::signaling_server::main();
}