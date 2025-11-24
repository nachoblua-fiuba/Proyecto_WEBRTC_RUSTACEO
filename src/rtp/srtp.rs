use openssl::symm::{encrypt, Cipher};
use openssl::pkey::PKey;
use openssl::sign::Signer;
use openssl::hash::MessageDigest;

/// Errores SRTP
#[derive(Debug, Clone, PartialEq)]
pub enum SrtpError {
    PacketTooShort,
    AuthenticationFailed,
    ReplayDetected,
    EncryptionFailed,
    DecryptionFailed,
}

impl std::fmt::Display for SrtpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SrtpError::PacketTooShort => write!(f, "Paquete demasiado corto"),
            SrtpError::AuthenticationFailed => write!(f, "Falló la autenticación del paquete"),
            SrtpError::ReplayDetected => write!(f, "Ataque de replay detectado"),
            SrtpError::EncryptionFailed => write!(f, "Falló el cifrado"),
            SrtpError::DecryptionFailed => write!(f, "Falló el descifrado"),
        }
    }
}

impl std::error::Error for SrtpError {}

/// Contexto SRTP para cifrar/descifrar paquetes RTP
pub struct SrtpContext {
    // Master keys (desde DTLS)
    master_key: [u8; 16],
    master_salt: [u8; 14],
    
    // Session keys (derivadas)
    session_enc_key: [u8; 16],
    session_auth_key: [u8; 20],
    session_salt: [u8; 14],
    
    // Estado para tracking
    roc: u32,           // Rollover Counter
    last_seq: u16,      // Último sequence number
    replay_window: u64, // Bitmap para replay protection
}

impl SrtpContext {
    /// Crea nuevo contexto SRTP con las master keys de DTLS
    pub fn new(master_key: [u8; 16], master_salt: [u8; 14], ssrc: u32) -> Self {
        let mut ctx = SrtpContext {
            master_key,
            master_salt,
            session_enc_key: [0; 16],
            session_auth_key: [0; 20],
            session_salt: [0; 14],
            roc: 0,
            last_seq: 0,
            replay_window: 0,
        };
        
        // Derivar session keys para este SSRC
        ctx.derive_session_keys(ssrc);
        ctx
    }
    
    /// Protege un paquete RTP convirtiéndolo en SRTP
    /// 
    /// Entrada: RTP packet (header + payload)
    /// Salida: SRTP packet (header + encrypted_payload + auth_tag)
    pub fn protect(&mut self, rtp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        if rtp_packet.len() < 12 {
            return Err(SrtpError::PacketTooShort);
        }
        
        // 1. Obtener longitud del header (puede incluir extensiones)
        let header_len = self.get_rtp_header_length(rtp_packet);
        let header = &rtp_packet[0..header_len];
        let payload = &rtp_packet[header_len..];
        
        // 2. Extraer campos del header
        let seq = u16::from_be_bytes([header[2], header[3]]);
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        
        // 3. Actualizar ROC y computar packet index
        self.update_roc(seq);
        let packet_index = ((self.roc as u64) << 16) | (seq as u64);
        
        // 4. Generar IV único para este paquete
        let iv = self.generate_iv(ssrc, packet_index);
        
        // 5. Cifrar payload con AES-128-CTR
        let encrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            payload
        ).map_err(|_| SrtpError::EncryptionFailed)?;
        
        // 6. Construir porción autenticada: header + encrypted_payload
        let mut srtp_packet = Vec::with_capacity(header.len() + encrypted_payload.len() + 10);
        srtp_packet.extend_from_slice(header);
        srtp_packet.extend_from_slice(&encrypted_payload);
        
        // 7. Computar authentication tag
        let auth_tag = self.compute_auth_tag(&srtp_packet, self.roc)?;
        
        // 8. Agregar auth tag (truncado a 80 bits = 10 bytes)
        srtp_packet.extend_from_slice(&auth_tag[0..10]);
        
        Ok(srtp_packet)
    }
    
    /// Desprotege un paquete SRTP convirtiéndolo de vuelta a RTP
    /// 
    /// Entrada: SRTP packet (header + encrypted_payload + auth_tag)
    /// Salida: RTP packet (header + payload)
    pub fn unprotect(&mut self, srtp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        const AUTH_TAG_LEN: usize = 10;
        
        if srtp_packet.len() < 12 + AUTH_TAG_LEN {
            return Err(SrtpError::PacketTooShort);
        }
        
        // 1. Separar el paquete
        let auth_tag_offset = srtp_packet.len() - AUTH_TAG_LEN;
        let packet_without_tag = &srtp_packet[0..auth_tag_offset];
        let received_auth_tag = &srtp_packet[auth_tag_offset..];
        
        let header_len = self.get_rtp_header_length(packet_without_tag);
        let header = &packet_without_tag[0..header_len];
        let encrypted_payload = &packet_without_tag[header_len..];
        
        // 2. Extraer campos
        let seq = u16::from_be_bytes([header[2], header[3]]);
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        
        // 3. Estimar packet index (manejar ROC)
        let packet_index = self.estimate_index(seq);
        let roc = (packet_index >> 16) as u32;
        
        // 4. VERIFICAR AUTH TAG PRIMERO (antes de descifrar)
        let computed_auth_tag = self.compute_auth_tag(packet_without_tag, roc)?;
        
        if !openssl::memcmp::eq(&computed_auth_tag[0..10], received_auth_tag) {
            return Err(SrtpError::AuthenticationFailed);
        }
        
        // 5. Verificar replay
        if !self.check_replay(packet_index) {
            return Err(SrtpError::ReplayDetected);
        }
        
        // 6. Generar mismo IV
        let iv = self.generate_iv(ssrc, packet_index);
        
        // 7. Descifrar payload (CTR mode: decrypt = encrypt)
        let decrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            encrypted_payload
        ).map_err(|_| SrtpError::DecryptionFailed)?;
        
        // 8. Actualizar estado
        self.roc = roc;
        self.last_seq = seq;
        self.update_replay_window(packet_index);
        
        // 9. Reconstruir paquete RTP
        let mut rtp_packet = Vec::with_capacity(header.len() + decrypted_payload.len());
        rtp_packet.extend_from_slice(header);
        rtp_packet.extend_from_slice(&decrypted_payload);
        
        Ok(rtp_packet)
    }
    
    // ========== Funciones de derivación de keys ==========
    
    fn derive_session_keys(&mut self, ssrc: u32) {
        // Derivar encryption key (label = 0x00)
        let enc_key = self.srtp_kdf(0x00, ssrc, 16);
        self.session_enc_key.copy_from_slice(&enc_key);
        
        // Derivar authentication key (label = 0x01)
        let auth_key = self.srtp_kdf(0x01, ssrc, 20);
        self.session_auth_key.copy_from_slice(&auth_key);
        
        // Derivar salt (label = 0x02)
        let salt = self.srtp_kdf(0x02, ssrc, 14);
        self.session_salt.copy_from_slice(&salt);
    }
    
    fn srtp_kdf(&self, label: u8, ssrc: u32, output_len: usize) -> Vec<u8> {
        // Construir key_id (14 bytes)
        let mut key_id = [0u8; 14];
        key_id[0] = label;
        key_id[7] = (ssrc >> 24) as u8;
        key_id[8] = (ssrc >> 16) as u8;
        key_id[9] = (ssrc >> 8) as u8;
        key_id[10] = ssrc as u8;
        
        // XOR con master_salt
        let mut x = [0u8; 16];
        for i in 0..14 {
            x[i] = key_id[i] ^ self.master_salt[i];
        }
        
        // Generar output usando AES-CTR
        let plaintext = vec![0u8; output_len];
        encrypt(
            Cipher::aes_128_ctr(),
            &self.master_key,
            Some(&x),
            &plaintext
        ).unwrap_or_else(|_| vec![0u8; output_len])
    }
    
    // ========== Funciones auxiliares ==========
    
    fn get_rtp_header_length(&self, rtp_packet: &[u8]) -> usize {
        if rtp_packet.len() < 12 {
            return 12;
        }
        
        let mut len = 12;
        
        // CSRC count
        let cc = rtp_packet[0] & 0x0F;
        len += (cc as usize) * 4;
        
        // Extension
        if (rtp_packet[0] & 0x10) != 0 && rtp_packet.len() >= len + 4 {
            let ext_len = u16::from_be_bytes([
                rtp_packet[len + 2],
                rtp_packet[len + 3]
            ]) as usize;
            len += 4 + (ext_len * 4);
        }
        
        len.min(rtp_packet.len())
    }
    
    fn update_roc(&mut self, seq: u16) {
        // Detectar rollover del sequence number
        if seq < self.last_seq && (self.last_seq - seq) > 32768 {
            self.roc += 1;
        }
        self.last_seq = seq;
    }
    
    fn estimate_index(&self, seq: u16) -> u64 {
        let v = self.roc;
        let s = self.last_seq;
        
        if s < 32768 {
            if (seq as i32 - s as i32) > 32768 {
                ((v.saturating_sub(1) as u64) << 16) | (seq as u64)
            } else {
                ((v as u64) << 16) | (seq as u64)
            }
        } else {
            if (s as i32 - seq as i32) > 32768 {
                (((v + 1) as u64) << 16) | (seq as u64)
            } else {
                ((v as u64) << 16) | (seq as u64)
            }
        }
    }
    
    fn generate_iv(&self, ssrc: u32, packet_index: u64) -> [u8; 16] {
        let mut iv = [0u8; 16];
        
        // Comenzar con session salt
        iv[0..14].copy_from_slice(&self.session_salt);
        
        // XOR con SSRC (bytes 4-7)
        iv[4] ^= (ssrc >> 24) as u8;
        iv[5] ^= (ssrc >> 16) as u8;
        iv[6] ^= (ssrc >> 8) as u8;
        iv[7] ^= ssrc as u8;
        
        // XOR con packet_index (bytes 8-13, 48 bits)
        iv[8] ^= ((packet_index >> 40) & 0xFF) as u8;
        iv[9] ^= ((packet_index >> 32) & 0xFF) as u8;
        iv[10] ^= ((packet_index >> 24) & 0xFF) as u8;
        iv[11] ^= ((packet_index >> 16) & 0xFF) as u8;
        iv[12] ^= ((packet_index >> 8) & 0xFF) as u8;
        iv[13] ^= (packet_index & 0xFF) as u8;
        
        iv
    }
    
    fn compute_auth_tag(&self, data: &[u8], roc: u32) -> Result<Vec<u8>, SrtpError> {
        let pkey = PKey::hmac(&self.session_auth_key)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        let mut signer = Signer::new(MessageDigest::sha1(), &pkey)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        signer.update(data)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        signer.update(&roc.to_be_bytes())
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        signer.sign_to_vec()
            .map_err(|_| SrtpError::AuthenticationFailed)
    }
    
    fn check_replay(&self, packet_index: u64) -> bool {
        const WINDOW_SIZE: u64 = 64;
        
        let current_max = ((self.roc as u64) << 16) | (self.last_seq as u64);
        
        if packet_index > current_max {
            return true; // Paquete nuevo
        }
        
        let delta = current_max - packet_index;
        if delta >= WINDOW_SIZE {
            return false; // Muy viejo
        }
        
        let bit = 1u64 << delta;
        (self.replay_window & bit) == 0 // No visto todavía
    }
    
    fn update_replay_window(&mut self, packet_index: u64) {
        const WINDOW_SIZE: u64 = 64;
        
        let current_max = ((self.roc as u64) << 16) | (self.last_seq as u64);
        
        if packet_index > current_max {
            let shift = packet_index - current_max;
            if shift < WINDOW_SIZE {
                self.replay_window <<= shift;
                self.replay_window |= 1;
            } else {
                self.replay_window = 1;
            }
        } else {
            let delta = current_max - packet_index;
            let bit = 1u64 << delta;
            self.replay_window |= bit;
        }
    }
}

// ========== SRTCP Context (para RTCP) ==========

pub struct SrtcpContext {
    // Master keys
    master_key: [u8; 16],
    master_salt: [u8; 14],
    
    // Session keys
    session_enc_key: [u8; 16],
    session_auth_key: [u8; 20],
    session_salt: [u8; 14],
    
    // SRTCP usa un índice explícito en lugar de ROC
    srtcp_index: u32,
    replay_window: u64,
    highest_index: u32,
}

impl SrtcpContext {
    pub fn new(master_key: [u8; 16], master_salt: [u8; 14], ssrc: u32) -> Self {
        let mut ctx = SrtcpContext {
            master_key,
            master_salt,
            session_enc_key: [0; 16],
            session_auth_key: [0; 20],
            session_salt: [0; 14],
            srtcp_index: 0,
            replay_window: 0,
            highest_index: 0,
        };
        
        ctx.derive_session_keys(ssrc);
        ctx
    }
    
    /// Protege un paquete RTCP convirtiéndolo en SRTCP
    pub fn protect(&mut self, rtcp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        if rtcp_packet.len() < 8 {
            return Err(SrtpError::PacketTooShort);
        }
        
        // RTCP: primeros 8 bytes permanecen en plaintext
        let header = &rtcp_packet[0..8];
        let payload = &rtcp_packet[8..];
        
        // Extraer SSRC (bytes 4-7)
        let ssrc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        
        // Usar índice SRTCP
        let srtcp_index = self.srtcp_index;
        self.srtcp_index += 1;
        
        // Generar IV
        let iv = self.generate_iv(ssrc, srtcp_index);
        
        // Cifrar payload
        let encrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            payload
        ).map_err(|_| SrtpError::EncryptionFailed)?;
        
        // Construir paquete SRTCP
        let mut srtcp_packet = Vec::new();
        srtcp_packet.extend_from_slice(header);
        srtcp_packet.extend_from_slice(&encrypted_payload);
        
        // Agregar SRTCP index con E bit (bit 31 = 1 para encrypted)
        let index_with_e_bit = srtcp_index | 0x80000000;
        srtcp_packet.extend_from_slice(&index_with_e_bit.to_be_bytes());
        
        // Computar auth tag
        let auth_tag = self.compute_auth_tag(&srtcp_packet)?;
        srtcp_packet.extend_from_slice(&auth_tag[0..10]);
        
        Ok(srtcp_packet)
    }
    
    /// Desprotege un paquete SRTCP
    pub fn unprotect(&mut self, srtcp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        const AUTH_TAG_LEN: usize = 10;
        const INDEX_LEN: usize = 4;
        
        if srtcp_packet.len() < 8 + INDEX_LEN + AUTH_TAG_LEN {
            return Err(SrtpError::PacketTooShort);
        }
        
        // Separar componentes
        let auth_tag_offset = srtcp_packet.len() - AUTH_TAG_LEN;
        let index_offset = auth_tag_offset - INDEX_LEN;
        
        let packet_without_tag = &srtcp_packet[0..auth_tag_offset];
        let received_auth_tag = &srtcp_packet[auth_tag_offset..];
        
        // Verificar auth tag primero
        let computed_auth_tag = self.compute_auth_tag(packet_without_tag)?;
        
        if !openssl::memcmp::eq(&computed_auth_tag[0..10], received_auth_tag) {
            return Err(SrtpError::AuthenticationFailed);
        }
        
        // Extraer índice
        let index_with_e = u32::from_be_bytes([
            srtcp_packet[index_offset],
            srtcp_packet[index_offset + 1],
            srtcp_packet[index_offset + 2],
            srtcp_packet[index_offset + 3],
        ]);
        
        let srtcp_index = index_with_e & 0x7FFFFFFF; // Quitar E bit
        
        // Verificar replay
        if !self.check_replay(srtcp_index) {
            return Err(SrtpError::ReplayDetected);
        }
        
        // Extraer partes
        let header = &srtcp_packet[0..8];
        let encrypted_payload = &srtcp_packet[8..index_offset];
        let ssrc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        
        // Generar IV
        let iv = self.generate_iv(ssrc, srtcp_index);
        
        // Descifrar
        let decrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            encrypted_payload
        ).map_err(|_| SrtpError::DecryptionFailed)?;
        
        // Actualizar replay window
        self.update_replay_window(srtcp_index);
        
        // Reconstruir RTCP
        let mut rtcp_packet = Vec::new();
        rtcp_packet.extend_from_slice(header);
        rtcp_packet.extend_from_slice(&decrypted_payload);
        
        Ok(rtcp_packet)
    }
    
    fn derive_session_keys(&mut self, ssrc: u32) {
        // Similar a SRTP pero para RTCP
        let enc_key = self.srtcp_kdf(0x03, ssrc, 16); // Label diferente para RTCP
        self.session_enc_key.copy_from_slice(&enc_key);
        
        let auth_key = self.srtcp_kdf(0x04, ssrc, 20);
        self.session_auth_key.copy_from_slice(&auth_key);
        
        let salt = self.srtcp_kdf(0x05, ssrc, 14);
        self.session_salt.copy_from_slice(&salt);
    }
    
    fn srtcp_kdf(&self, label: u8, ssrc: u32, output_len: usize) -> Vec<u8> {
        let mut key_id = [0u8; 14];
        key_id[0] = label;
        key_id[7] = (ssrc >> 24) as u8;
        key_id[8] = (ssrc >> 16) as u8;
        key_id[9] = (ssrc >> 8) as u8;
        key_id[10] = ssrc as u8;
        
        let mut x = [0u8; 16];
        for i in 0..14 {
            x[i] = key_id[i] ^ self.master_salt[i];
        }
        
        let plaintext = vec![0u8; output_len];
        encrypt(
            Cipher::aes_128_ctr(),
            &self.master_key,
            Some(&x),
            &plaintext
        ).unwrap_or_else(|_| vec![0u8; output_len])
    }
    
    fn generate_iv(&self, ssrc: u32, srtcp_index: u32) -> [u8; 16] {
        let mut iv = [0u8; 16];
        iv[0..14].copy_from_slice(&self.session_salt);
        
        // XOR con SSRC
        iv[4] ^= (ssrc >> 24) as u8;
        iv[5] ^= (ssrc >> 16) as u8;
        iv[6] ^= (ssrc >> 8) as u8;
        iv[7] ^= ssrc as u8;
        
        // XOR con SRTCP index
        iv[8] ^= (srtcp_index >> 24) as u8;
        iv[9] ^= (srtcp_index >> 16) as u8;
        iv[10] ^= (srtcp_index >> 8) as u8;
        iv[11] ^= srtcp_index as u8;
        
        iv
    }
    
    fn compute_auth_tag(&self, data: &[u8]) -> Result<Vec<u8>, SrtpError> {
        let pkey = PKey::hmac(&self.session_auth_key)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        let mut signer = Signer::new(MessageDigest::sha1(), &pkey)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        signer.update(data)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        
        signer.sign_to_vec()
            .map_err(|_| SrtpError::AuthenticationFailed)
    }
    
    fn check_replay(&self, index: u32) -> bool {
        if index > self.highest_index {
            return true;
        }
        
        let delta = self.highest_index - index;
        if delta >= 64 {
            return false;
        }
        
        let bit = 1u64 << delta;
        (self.replay_window & bit) == 0
    }
    
    fn update_replay_window(&mut self, index: u32) {
        if index > self.highest_index {
            let shift = index - self.highest_index;
            if shift < 64 {
                self.replay_window <<= shift;
                self.replay_window |= 1;
            } else {
                self.replay_window = 1;
            }
            self.highest_index = index;
        } else {
            let delta = self.highest_index - index;
            let bit = 1u64 << delta;
            self.replay_window |= bit;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_srtp_protect_unprotect() {
        // Master keys simulados (normalmente vienen de DTLS)
        let master_key = [0xAB; 16];
        let master_salt = [0xCD; 14];
        let ssrc = 0x12345678;
        
        let mut sender_ctx = SrtpContext::new(master_key, master_salt, ssrc);
        let mut receiver_ctx = SrtpContext::new(master_key, master_salt, ssrc);
        
        // Crear paquete RTP simple
        let mut rtp_packet = vec![
            0x80, 0x60, // V=2, PT=96
            0x00, 0x01, // Seq = 1
            0x00, 0x00, 0x00, 0x64, // Timestamp = 100
            0x12, 0x34, 0x56, 0x78, // SSRC
        ];
        rtp_packet.extend_from_slice(b"Hello SRTP!"); // Payload
        
        // Proteger (RTP -> SRTP)
        let srtp_packet = sender_ctx.protect(&rtp_packet).unwrap();
        
        // Verificar que es más largo (agregó auth tag)
        assert_eq!(srtp_packet.len(), rtp_packet.len() + 10);
        
        // Desproteger (SRTP -> RTP)
        let recovered_rtp = receiver_ctx.unprotect(&srtp_packet).unwrap();
        
        // Verificar que recuperamos el paquete original
        assert_eq!(recovered_rtp, rtp_packet);
    }
    
    #[test]
    fn test_srtp_tampered_packet() {
        let master_key = [0xAB; 16];
        let master_salt = [0xCD; 14];
        let ssrc = 0x12345678;
        
        let mut sender_ctx = SrtpContext::new(master_key, master_salt, ssrc);
        let mut receiver_ctx = SrtpContext::new(master_key, master_salt, ssrc);
        
        let rtp_packet = vec![
            0x80, 0x60, 0x00, 0x01,
            0x00, 0x00, 0x00, 0x64,
            0x12, 0x34, 0x56, 0x78,
            0x48, 0x65, 0x6C, 0x6C, 0x6F, // "Hello"
        ];
        
        let mut srtp_packet = sender_ctx.protect(&rtp_packet).unwrap();
        
        // Modificar un byte del payload cifrado
        srtp_packet[15] ^= 0xFF;
        
        // Debe fallar la autenticación
        let result = receiver_ctx.unprotect(&srtp_packet);
        assert!(matches!(result, Err(SrtpError::AuthenticationFailed)));
    }
}