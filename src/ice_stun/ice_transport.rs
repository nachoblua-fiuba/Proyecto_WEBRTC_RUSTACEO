use crate::ice_stun::component::Component;
use std::fmt;
use std::net::SocketAddr;
use std::net::UdpSocket;
use std::sync::Arc;
use crate::dtls::dtls_wrapper::{DtlsTransport, DtlsError, SrtpKeys};

pub struct IceTransport {
    socket: Arc<UdpSocket>,  // Cambiado a Arc<UdpSocket>
    component: Component,
    remote_addr: SocketAddr,
    dtls: Option<DtlsTransport>,
}

impl IceTransport {
    // Constructor actualizado para recibir Arc<UdpSocket>
    pub fn new(socket: Arc<UdpSocket>, component: Component, remote_addr: SocketAddr) -> Self {
        Self { 
            socket, 
            component, 
            remote_addr,
            dtls: None,
        }
    }
    
    // Inicializa el transporte DTLS
    pub fn init_dtls(&mut self) -> Result<(), DtlsError> {
        let is_client = self.component == Component::RTP;
        let socket_clone = self.socket.try_clone()
            .map_err(|e| DtlsError::HandshakeFailed(format!("Failed to clone socket: {}", e)))?;
        let dtls = DtlsTransport::new(socket_clone, is_client)?;
        self.dtls = Some(dtls);
        Ok(())
    }
    
    // Inicializa el transporte DTLS con el rol especificado
    pub fn init_dtls_with_role(&mut self, is_client: bool) -> Result<(), DtlsError> {
        println!("[IceTransport] Inicializando DTLS para {:?} como {}", 
            self.component,
            if is_client { "cliente" } else { "servidor" }
        );
        let socket_clone = self.socket.try_clone()
            .map_err(|e| DtlsError::HandshakeFailed(format!("Failed to clone socket: {}", e)))?;
        let dtls = DtlsTransport::new(socket_clone, is_client)?;
        self.dtls = Some(dtls);
        Ok(())
    }
    
    // Conecta el transporte DTLS al peer remoto
    pub fn connect_dtls(&mut self) -> Result<(), DtlsError> {
        if let Some(dtls) = &mut self.dtls {
            dtls.connect(self.remote_addr)
        } else {
            Err(DtlsError::HandshakeFailed("DTLS transport not initialized".into()))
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
    
    // Obtiene las claves SRTP derivadas de DTLS
    pub fn get_srtp_keys(&self) -> Result<SrtpKeys, DtlsError> {
        // TODO: Implementar obtención real de claves SRTP
        Err(DtlsError::CryptoError("SRTP keys not implemented".into()))
    }
    
    pub fn is_dtls_connected(&self) -> bool {
        self.dtls.as_ref().map(|d| d.is_connected()).unwrap_or(false)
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
        Self {
            socket: Arc::clone(&self.socket),
            component: self.component,
            remote_addr: self.remote_addr,
            dtls: None,
        }
    }
}

impl fmt::Display for IceTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.socket.local_addr() {
            Ok(addr) => write!(f, "IceTransport({:?}  {} - {})", self.component, addr, self.remote_addr),
            Err(_) => write!(f, "IceTransport({:?} @ <unknown>)", self.component),
        }
    }
}