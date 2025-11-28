use rustls::ServerConnection;
use std::io::{Write};
use std::net::TcpStream;
use std::io::{BufReader};
use std::io::BufRead;
use std::io::Read;

pub struct TlsStream {
    stream: rustls::StreamOwned<ServerConnection, TcpStream>,
}

impl TlsStream {
    pub fn new(conn: ServerConnection, socket: TcpStream) -> Self {
        Self {
            stream: rustls::StreamOwned::new(conn, socket),
        }
    }
    pub fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(data)?;
        self.stream.flush()
    }

    pub fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
        let mut reader = BufReader::new(&mut self.stream);
        reader.read_line(buf)
    }

    pub fn set_nonblocking(&mut self) -> std::io::Result<()> {
        self.stream.get_ref().set_nonblocking(true)
    }

    pub fn try_read_message(&mut self) -> std::io::Result<Option<String>> {
        let mut buf = [0u8; 4096];

        match self.stream.read(&mut buf) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                let s = String::from_utf8_lossy(&buf[..n]).to_string();
                return Ok(Some(s));
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        }
    }

    pub fn is_closed(&mut self) -> bool {
        let conn = &self.stream.conn;
        let sock = &self.stream.sock;
        if !conn.wants_read() && !conn.wants_write() {
            return true;
        }
        let mut buf = [0u8; 1];
        match sock.peek(&mut buf) {
            Ok(0) => {
                return true;
            }
            Ok(_) => {
                return false;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                return false;
            }
            Err(_) => {
                return true;
            }
        }
    }
}
