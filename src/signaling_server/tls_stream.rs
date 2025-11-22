use rustls::ServerConnection;
use std::io::{Read, Write};
use std::net::TcpStream;

/// Wrapper para rustls::Stream que implementa Read/Write
pub struct TlsStream {
    stream: rustls::StreamOwned<ServerConnection, TcpStream>,
}

impl TlsStream {
    pub fn new(connection: ServerConnection, socket: TcpStream) -> Self {
        Self {
            stream: rustls::StreamOwned::new(connection, socket),
        }
    }

    pub fn try_clone(&self) -> Result<Self, std::io::Error> {
        // Clonar el socket subyacente
        let _socket_clone = self.stream.sock.try_clone()?;

        // Crear una nueva conexión TLS
        // no necesitamos clonar
        // ya que manejamos lectura y escritura en el mismo hilo
        Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "TLS stream cloning not supported",
        ))
    }
}

impl Read for TlsStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.stream.read(buf)
    }
}

impl Write for TlsStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.stream.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}
