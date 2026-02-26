use crate::dtls::dtls_wrapper::{DtlsError, DtlsTransport, SrtpKeys};
use crate::ice_stun::component::Component;
use crate::logging::logger::SimpleLogger;
use std::fmt;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::Arc;

pub struct IceTransport {
    socket: Arc<UdpSocket>,
    component: Component,
    remote_addr: SocketAddr,
    dtls: Option<DtlsTransport>,
    logger: SimpleLogger,
}

impl IceTransport {
    pub fn new(
        socket: Arc<UdpSocket>,
        component: Component,
        remote_addr: SocketAddr,
        logger: SimpleLogger,
    ) -> Self {
        logger.info(&format!(
            "Creando IceTransport para {:?} -> {}",
            component, remote_addr
        ));

        Self {
            socket,
            component,
            remote_addr,
            dtls: None,
            logger,
        }
    }

    // Inicializa el transporte DTLS
    pub fn init_dtls(&mut self) -> Result<(), DtlsError> {
        let is_client = self.component == Component::RTP;
        let socket_clone = self
            .socket
            .try_clone()
            .map_err(|e| DtlsError::HandshakeFailed(format!("Failed to clone socket: {}", e)))?;
        let dtls = DtlsTransport::new(socket_clone, is_client)?;
        self.dtls = Some(dtls);
        Ok(())
    }

    // Inicializa el transporte DTLS con el rol especificado
    pub fn init_dtls_with_role(&mut self, is_client: bool) -> Result<(), DtlsError> {
        self.logger.info(&format!(
            "Inicializando DTLS como {}",
            if is_client { "cliente" } else { "servidor" }
        ));
        let socket_clone = self.socket.try_clone().map_err(|e| {
            self.logger.error(&format!("Error clonando socket: {}", e));
            DtlsError::HandshakeFailed(format!("Failed to clone socket: {}", e))
        })?;
        let dtls = DtlsTransport::new(socket_clone, is_client)?;
        self.dtls = Some(dtls);
        self.logger.info("DTLS inicializado correctamente");
        Ok(())
    }

    // Conecta el transporte DTLS al peer remoto
    pub fn connect_dtls(&mut self) -> Result<(), DtlsError> {
        if let Some(dtls) = &mut self.dtls {
            self.logger.info("Iniciando handshake DTLS...");
            dtls.connect(self.remote_addr)?;
            self.logger.info("Handshake DTLS completado");
            Ok(())
        } else {
            self.logger.error("DTLS no inicializado");
            Err(DtlsError::HandshakeFailed(
                "DTLS transport not initialized".into(),
            ))
        }
    }

    // Encripta datos usando DTLS
    pub fn encrypt_data(&mut self, data: &[u8]) -> Result<Vec<u8>, DtlsError> {
        if let Some(dtls) = &mut self.dtls {
            dtls.encrypt_data(data)
        } else {
            Err(DtlsError::CryptoError("DTLS not connected".into()))
        }
    }

    // Desencripta datos usando DTLS
    pub fn decrypt_data(&mut self, data: &[u8]) -> Result<Vec<u8>, DtlsError> {
        if let Some(dtls) = &mut self.dtls {
            dtls.decrypt_data(data)
        } else {
            Err(DtlsError::CryptoError("DTLS not connected".into()))
        }
    }

    pub fn export_srtp_keys(&self) -> Result<SrtpKeys, DtlsError> {
        if let Some(dtls) = &self.dtls {
            dtls.export_srtp_keys()
        } else {
            self.logger
                .error("DTLS no inicializado para exportar claves");
            Err(DtlsError::CryptoError("DTLS not initialized".into()))
        }
    }

    /// Obtiene el material de claves SRTP como array de 60 bytes
    pub fn get_srtp_keying_material(&self) -> Result<[u8; 60], DtlsError> {
        self.logger.debug("Exportando claves SRTP");
        let keys = self.export_srtp_keys()?;

        let mut material = [0u8; 60];
        material[0..16].copy_from_slice(&keys.client_write_key);
        material[16..32].copy_from_slice(&keys.server_write_key);
        material[32..46].copy_from_slice(&keys.client_write_salt);
        material[46..60].copy_from_slice(&keys.server_write_salt);

        self.logger.info("Claves SRTP exportadas exitosamente");
        Ok(material)
    }

    // Obtiene las claves SRTP derivadas de DTLS
    pub fn get_srtp_keys(&self) -> Result<SrtpKeys, DtlsError> {
        // TODO: Implementar obtención real de claves SRTP
        Err(DtlsError::CryptoError("SRTP keys not implemented".into()))
    }

    pub fn is_dtls_connected(&self) -> bool {
        self.dtls
            .as_ref()
            .map(|d| d.is_connected())
            .unwrap_or(false)
    }

    pub fn socket(&self) -> &Arc<UdpSocket> {
        &self.socket
    }

    pub fn component(&self) -> &Component {
        &self.component
    }

    pub fn remote_addr(&self) -> &SocketAddr {
        &self.remote_addr
    }
}

impl Clone for IceTransport {
    fn clone(&self) -> Self {
        let logger = SimpleLogger::new(&format!("ICE_CLONE_{:?}", self.component), "ice.log");
        logger.info("Clonando IceTransport");
        Self {
            socket: Arc::clone(&self.socket),
            component: self.component,
            remote_addr: self.remote_addr,
            dtls: None,
            logger,
        }
    }
}

impl fmt::Display for IceTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.socket.local_addr() {
            Ok(addr) => write!(
                f,
                "IceTransport({:?}  {} - {})",
                self.component, addr, self.remote_addr
            ),
            Err(_) => write!(f, "IceTransport({:?} @ <unknown>)", self.component),
        }
    }
}
