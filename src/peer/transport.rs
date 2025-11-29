use crate::peer::errors::PeerError;
use crate::protocol;
use std::io::{BufReader, Write};
use std::net::TcpStream;
use rustls::{ClientConnection, StreamOwned};
use crate::logger::logger::SimpleLogger;

pub trait Transport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError>;
    fn receive(&mut self) -> Result<Vec<u8>, PeerError>;
}

pub struct TcpTransport {
    reader: BufReader<TcpStream>,
    logger: SimpleLogger,
}

impl TcpTransport {
    pub fn new(stream: TcpStream) -> Self {
        let logger = SimpleLogger::new("TcpTransport", "peer.log");
        logger.info("Transporte TCP inicializado");
        TcpTransport {
            reader: BufReader::new(stream),
            logger,
        }
    }
}

impl Transport for TcpTransport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError> {
        self.reader
            .get_mut()
            .write_all(data)
            .map_err(|e| {
                self.logger.error(&format!("Error enviando datos TCP: {}", e));
                PeerError::ConnectionError(format!("Error enviando datos: {:?}", e))
            })
    }

    fn receive(&mut self) -> Result<Vec<u8>, PeerError> {
        let msg = protocol::io::read_until_delimiter(&mut self.reader, "|\n")
            .map_err(|e| {
                self.logger.error(&format!("Error recibiendo datos TCP: {}", e));
                PeerError::ConnectionError(e.to_string())
            })?;
        match msg {
            Some(text) => Ok(text.into_bytes()),
            None => {
                self.logger.warn("Conexión TCP cerrada por el servidor");
                Err(PeerError::ConnectionError("Conexión cerrada".into()))
            }
        }
    }
}

pub struct TlsTransport {
    reader: BufReader<StreamOwned<ClientConnection, TcpStream>>,
    logger: SimpleLogger,
}

impl TlsTransport {
    /// Crea un nuevo TlsTransport a partir de una conexión TLS establecida
    pub fn new(tls_conn: ClientConnection, stream: TcpStream) -> Self {
        let logger = SimpleLogger::new("TlsTransport", "peer.log");
        logger.info("Transporte TLS inicializado");
        let tls_stream = StreamOwned::new(tls_conn, stream);
        TlsTransport {
            reader: BufReader::new(tls_stream),
            logger,
        }
    }
}

impl Transport for TlsTransport {
    fn send(&mut self, data: &[u8]) -> Result<(), PeerError> {
        self.reader
            .get_mut()
            .write_all(data)
            .map_err(|e| {
                self.logger.error(&format!("Error enviando datos TLS: {}", e));
                PeerError::ConnectionError(format!("Error enviando datos TLS: {:?}", e))
            })
    }

    fn receive(&mut self) -> Result<Vec<u8>, PeerError> {
        let msg = protocol::io::read_until_delimiter(&mut self.reader, "|\n")
            .map_err(|e| {
                self.logger.error(&format!("Error recibiendo datos TLS: {}", e));
                PeerError::ConnectionError(e.to_string())
            })?;

        match msg {
            Some(text) => Ok(text.into_bytes()),
            None => {
                self.logger.warn("Conexión TLS cerrada por el servidor");
                Err(PeerError::ConnectionError("Conexión TLS cerrada".into()))
            }
        }
    }
}