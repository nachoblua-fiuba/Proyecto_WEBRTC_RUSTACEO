use crate::logger::SimpleLogger;
use std::io::{Read, Write};
use std::net::{SocketAddr, UdpSocket};
use udp_dtls::{Certificate, DtlsAcceptor, DtlsConnector, DtlsStream, Identity, UdpChannel};

#[derive(Debug)]
pub enum DtlsError {
    IoError(std::io::Error),
    HandshakeFailed(String),
    CryptoError(String),
    ConfigError(String),
}

impl std::fmt::Display for DtlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            DtlsError::IoError(e) => write!(f, "IO Error: {}", e),
            DtlsError::HandshakeFailed(msg) => write!(f, "Handshake Failed: {}", msg),
            DtlsError::CryptoError(msg) => write!(f, "Crypto Error: {}", msg),
            DtlsError::ConfigError(msg) => write!(f, "Config Error: {}", msg),
        }
    }
}

impl From<std::io::Error> for DtlsError {
    fn from(err: std::io::Error) -> Self {
        DtlsError::IoError(err)
    }
}

#[derive(Debug, Clone)]
pub struct SrtpKeys {
    pub client_write_key: Vec<u8>,
    pub server_write_key: Vec<u8>,
    pub client_write_salt: Vec<u8>,
    pub server_write_salt: Vec<u8>,
}

pub struct DtlsTransport {
    socket: UdpSocket,
    is_client: bool,
    stream: Option<DtlsStream<UdpChannel>>,
    connected: bool,
    logger: SimpleLogger, // Agregar logger
}

impl DtlsTransport {
    /// Crea un nuevo transporte DTLS
    pub fn new(socket: UdpSocket, is_client: bool) -> Result<Self, DtlsError> {
        let role = if is_client { "client" } else { "server" };
        let logger = SimpleLogger::new(&format!("DtlsTransport-{}", role), "videocall.log");

        logger.info(&format!("Creando nuevo transporte DTLS como {}", role));

        Ok(Self {
            socket,
            is_client,
            stream: None,
            connected: false,
            logger,
        })
    }

    /// Conecta al peer remoto y realiza el handshake DTLS
    pub fn connect(&mut self, remote_addr: SocketAddr) -> Result<(), DtlsError> {
        self.logger.info(&format!(
            "Iniciando conexión DTLS como {} hacia {}",
            if self.is_client {
                "cliente"
            } else {
                "servidor"
            },
            remote_addr
        ));

        let channel = UdpChannel {
            socket: self.socket.try_clone().map_err(|e| {
                self.logger.error(&format!("Error clonando socket: {}", e));
                e
            })?,
            remote_addr,
        };

        let stream = if self.is_client {
            self.connect_as_client(channel)?
        } else {
            self.connect_as_server(channel)?
        };

        self.stream = Some(stream);
        self.connected = true;

        self.logger.info("Handshake DTLS completado exitosamente");
        Ok(())
    }

    /// Conecta como cliente DTLS
    fn connect_as_client(&self, channel: UdpChannel) -> Result<DtlsStream<UdpChannel>, DtlsError> {
        println!("[DTLS-Client] Cargando certificados...");

        let root_ca_bytes = include_bytes!("../certificates/root-ca.der");
        let root_ca = Certificate::from_der(root_ca_bytes).map_err(|e| {
            self.logger.error(&format!("Error cargando CA: {:?}", e));
            DtlsError::ConfigError(format!("Error cargando CA: {:?}", e))
        })?;
        let connector = DtlsConnector::builder()
            .add_root_certificate(root_ca)
            .danger_accept_invalid_hostnames(true)
            .build()
            .map_err(|e| {
                self.logger
                    .error(&format!("Error creando connector: {:?}", e));
                DtlsError::ConfigError(format!("Error creando connector: {:?}", e))
            })?;

        self.logger.info("Iniciando handshake como cliente DTLS...");

        match connector.connect("foobar.com", channel) {
            Ok(stream) => {
                return Ok(stream);
            }
            Err(udp_dtls::HandshakeError::WouldBlock(mut mid)) => {
                self.logger.info("Handshake DTLS en progreso (cliente)...");
                loop {
                    match mid.handshake() {
                        Ok(stream) => return Ok(stream),
                        Err(udp_dtls::HandshakeError::WouldBlock(next_mid)) => {
                            mid = next_mid;
                            continue;
                        }
                        Err(other) => {
                            self.logger
                                .error(&format!("Error en handshake DTLS (cliente): {:?}", other));
                            return Err(DtlsError::HandshakeFailed(format!("{:?}", other)));
                        }
                    }
                }
            }
            Err(other) => {
                self.logger
                    .error(&format!("Error en handshake DTLS (cliente): {:?}", other));
                return Err(DtlsError::HandshakeFailed(format!("{:?}", other)));
            }
        }
    }

    /// Conecta como servidor DTLS
    fn connect_as_server(&self, channel: UdpChannel) -> Result<DtlsStream<UdpChannel>, DtlsError> {
        self.logger.info("Cargando identidad para servidor DTLS...");

        let identity_bytes = include_bytes!("../certificates/identity.p12");
        let identity = Identity::from_pkcs12(identity_bytes, "mypass").map_err(|e| {
            self.logger
                .error(&format!("Error cargando identidad: {:?}", e));
            DtlsError::ConfigError(format!("Error cargando identidad: {:?}", e))
        })?;

        let acceptor = DtlsAcceptor::builder(identity).build().map_err(|e| {
            self.logger
                .error(&format!("Error creando acceptor: {:?}", e));
            DtlsError::ConfigError(format!("Error creando acceptor: {:?}", e))
        })?;

        self.logger.info("Realizando handshake como servidor DTLS");

        // Primer intento
        match acceptor.accept(channel) {
            Ok(stream) => {
                return Ok(stream);
            }
            Err(udp_dtls::HandshakeError::WouldBlock(mut mid)) => {
                // Seguimos el handshake de forma incremental
                loop {
                    match mid.handshake() {
                        Ok(stream) => return Ok(stream),
                        Err(udp_dtls::HandshakeError::WouldBlock(next_mid)) => {
                            mid = next_mid;
                            // seguimos esperando más paquetes UDP
                            continue;
                        }
                        Err(other) => {
                            self.logger
                                .error(&format!("Error en handshake servidor DTLS: {:?}", other));
                            return Err(DtlsError::HandshakeFailed(format!("{:?}", other)));
                        }
                    }
                }
            }
            Err(other) => {
                self.logger
                    .error(&format!("Error en handshake servidor DTLS: {:?}", other));
                return Err(DtlsError::HandshakeFailed(format!("{:?}", other)));
            }
        }
    }

    /// Encripta datos usando DTLS
    pub fn encrypt_data(&mut self, data: &[u8]) -> Result<Vec<u8>, DtlsError> {
        if !self.connected {
            return Err(DtlsError::CryptoError("DTLS no conectado".into()));
        }

        let stream = self.stream.as_mut().ok_or_else(|| {
            self.logger.error("Stream no disponible para encriptación");
            DtlsError::CryptoError("Stream no disponible".into())
        })?;

        stream.write_all(data).map_err(|e| {
            self.logger
                .error(&format!("Error escribiendo datos encriptados: {}", e));
            DtlsError::CryptoError(format!("Error escribiendo: {}", e))
        })?;

        Ok(data.to_vec())
    }

    /// Desencripta datos usando DTLS
    pub fn decrypt_data(&mut self, data: &[u8]) -> Result<Vec<u8>, DtlsError> {
        if !self.connected {
            return Err(DtlsError::CryptoError("DTLS no conectado".into()));
        }

        let stream = self.stream.as_mut().ok_or_else(|| {
            self.logger
                .error("Stream no disponible para desencriptación");
            DtlsError::CryptoError("Stream no disponible".into())
        })?;

        let mut buffer = vec![0u8; data.len()];
        let n = stream.read(&mut buffer).map_err(|e| {
            self.logger
                .error(&format!("Error leyendo datos desencriptados: {}", e));
            DtlsError::CryptoError(format!("Error leyendo: {}", e))
        })?;

        buffer.truncate(n);
        Ok(buffer)
    }

    /// Exporta las claves SRTP desde el contexto DTLS
    pub fn export_srtp_keys(&self) -> Result<SrtpKeys, DtlsError> {
        if !self.connected {
            return Err(DtlsError::CryptoError("DTLS no conectado".into()));
        }

        let stream = self
            .stream
            .as_ref()
            .ok_or_else(|| DtlsError::CryptoError("Stream no disponible".into()))?;

        let key_material = stream
            .keying_material(60)
            .map_err(|e| DtlsError::CryptoError(format!("Error exportando claves: {:?}", e)))?;

        // se divide el material según RFC
        let client_write_key = key_material[0..16].to_vec();
        let server_write_key = key_material[16..32].to_vec();
        let client_write_salt = key_material[32..46].to_vec();
        let server_write_salt = key_material[46..60].to_vec();

        Ok(SrtpKeys {
            client_write_key,
            server_write_key,
            client_write_salt,
            server_write_salt,
        })
    }

    /// Verifica si la conexión DTLS está establecida
    pub fn is_connected(&self) -> bool {
        self.connected
    }

    /// Obtiene referencia al stream DTLS
    pub fn stream(&self) -> Option<&DtlsStream<UdpChannel>> {
        self.stream.as_ref()
    }

    /// Obtiene referencia mutable al stream DTLS
    pub fn stream_mut(&mut self) -> Option<&mut DtlsStream<UdpChannel>> {
        self.stream.as_mut()
    }

    /// Cierra la conexión DTLS
    pub fn shutdown(&mut self) -> Result<(), DtlsError> {
        if let Some(stream) = &mut self.stream {
            stream.shutdown().map_err(|e| {
                self.logger
                    .error(&format!("Error durante shutdown DTLS: {}", e));
                DtlsError::IoError(e)
            })?;
            self.connected = false;
        }
        Ok(())
    }
}

impl Drop for DtlsTransport {
    fn drop(&mut self) {
        if self.connected {
            let _ = self.shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::UdpSocket;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_dtls_handshake() {
        let server_socket = UdpSocket::bind("127.0.0.1:0").expect("Bind server");
        let client_socket = UdpSocket::bind("127.0.0.1:0").expect("Bind client");

        let server_addr = server_socket.local_addr().expect("Server addr");
        let client_addr = client_socket.local_addr().expect("Client addr");

        let server_handle = thread::spawn(move || {
            let mut server = DtlsTransport::new(server_socket, false).expect("Create server");
            server.connect(client_addr).expect("Server connect");
        });

        thread::sleep(Duration::from_millis(100));

        let mut client = DtlsTransport::new(client_socket, true).expect("Create client");
        client.connect(server_addr).expect("Client connect");

        server_handle.join().expect("Server thread");

        assert!(client.is_connected());
    }
}
