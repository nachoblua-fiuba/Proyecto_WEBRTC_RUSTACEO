use crate::peer::errors::PeerError;
use crate::protocol;
use std::io::{BufReader, Write};
use std::net::TcpStream;
use rustls::{ClientConnection, StreamOwned};

pub trait Transport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError>;
    fn receive(&mut self) -> Result<Vec<u8>, PeerError>;
}

pub struct TcpTransport {
    reader: BufReader<TcpStream>,
}

impl TcpTransport {
    pub fn new(stream: TcpStream) -> Self {
        TcpTransport {
            reader: BufReader::new(stream),
        }
    }
}

impl Transport for TcpTransport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError> {
        self.reader
            .get_mut()
            .write_all(data)
            .map_err(|e| PeerError::ConnectionError(format!("Error enviando datos: {:?}", e)))
    }

    fn receive(&mut self) -> Result<Vec<u8>, PeerError> {
        let msg = protocol::io::read_until_delimiter(&mut self.reader, "|\n")
            .map_err(|e| PeerError::ConnectionError(e.to_string()))?;

        match msg {
            Some(text) => Ok(text.into_bytes()),
            None => Err(PeerError::ConnectionError("Conexión cerrada".into())),
        }
    }
}

pub struct TlsTransport {
    reader: BufReader<StreamOwned<ClientConnection, TcpStream>>,
}

impl TlsTransport {
    /// Crea un nuevo TlsTransport a partir de una conexión TLS establecida
    pub fn new(tls_conn: ClientConnection, stream: TcpStream) -> Self {
        let tls_stream = StreamOwned::new(tls_conn, stream);
        TlsTransport {
            reader: BufReader::new(tls_stream),
        }
    }
}

impl Transport for TlsTransport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError> {
        self.reader
            .get_mut()
            .write_all(data)
            .map_err(|e| PeerError::ConnectionError(format!("Error enviando datos TLS: {:?}", e)))
    }

    fn receive(&mut self) -> Result<Vec<u8>, PeerError> {
        let msg = protocol::io::read_until_delimiter(&mut self.reader, "|\n")
            .map_err(|e| PeerError::ConnectionError(e.to_string()))?;

        match msg {
            Some(text) => Ok(text.into_bytes()),
            None => Err(PeerError::ConnectionError("Conexión TLS cerrada".into())),
        }
    }
}