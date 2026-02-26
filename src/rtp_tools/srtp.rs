use openssl::hash::MessageDigest;
use openssl::pkey::PKey;
use openssl::sign::Signer;
use openssl::symm::{Cipher, encrypt};

use crate::logging::logger::Logger;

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

/// contexto SRTP para cifrar/descifrar paquetes RTP
pub struct SrtpContext {
    // master keys (desde DTLS)
    master_key: [u8; 16],
    master_salt: [u8; 14],

    // session keys (derivadas)
    session_enc_key: [u8; 16],
    session_auth_key: [u8; 20],
    session_salt: [u8; 14],

    // estado
    roc: u32,
    last_seq: u16,
    highest_seq: u16,  // track highest seq seen for ROC estimation
    replay_window: u64,
}

impl SrtpContext {
    /// crea nuevo contexto SRTP con las master keys de DTLS
    pub fn new(master_key: [u8; 16], master_salt: [u8; 14], ssrc: u32) -> Self {
        let mut ctx = SrtpContext {
            master_key,
            master_salt,
            session_enc_key: [0; 16],
            session_auth_key: [0; 20],
            session_salt: [0; 14],
            roc: 0,
            last_seq: 0,
            highest_seq: 0,
            replay_window: 0,
        };

        // derivar session keys para este SSRC
        ctx.derive_session_keys(ssrc);
        ctx
    }

    /// "protege" un paquete RTP convirtiendolo en SRTP
    ///
    /// input: paquete RTP (header + payload)
    /// output: paquete SRTP (header + encrypted_payload + auth_tag)
    pub fn protect(&mut self, rtp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        if rtp_packet.len() < 12 {
            return Err(SrtpError::PacketTooShort);
        }

        // obtener longitud del header
        let header_len = self.get_rtp_header_length(rtp_packet);
        let header = &rtp_packet[0..header_len];
        let payload = &rtp_packet[header_len..];

        // extraer campos del header
        let seq = u16::from_be_bytes([header[2], header[3]]);
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);

        // actualizar ROC y calcular packet index
        self.update_roc(seq);
        let packet_index = ((self.roc as u64) << 16) | (seq as u64);

        // generar IV
        let iv = self.generate_iv(ssrc, packet_index);

        // cifrar payload con AES-128-CTR
        let encrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            payload,
        )
        .map_err(|e| {
            let logger = Logger::new("SRTP", "rtp.log");
            logger.error(&format!("fallo en cifrado AES-CTR: {:?}", e));
            SrtpError::EncryptionFailed
        })?;

        // construir parte autenticada: header + encrypted_payload
        let mut srtp_packet = Vec::with_capacity(header.len() + encrypted_payload.len() + 10);
        srtp_packet.extend_from_slice(header);
        srtp_packet.extend_from_slice(&encrypted_payload);

        // calcular authentication tag
        let auth_tag = self.compute_auth_tag(&srtp_packet, self.roc)?;

        // agregar auth tag (truncado a 10 bytes)
        srtp_packet.extend_from_slice(&auth_tag[0..10]);

        Ok(srtp_packet)
    }

    /// desprotege un paquete SRTP convirtiendolo de vuelta a RTP
    ///
    /// input: paquete SRTP (header + encrypted_payload + auth_tag)
    /// output: paquete RTP (header + payload)
    pub fn unprotect(&mut self, srtp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        const AUTH_TAG_LEN: usize = 10;

        if srtp_packet.len() < 12 + AUTH_TAG_LEN {
            return Err(SrtpError::PacketTooShort);
        }

        // extraer partes del paquete
        let auth_tag_offset = srtp_packet.len() - AUTH_TAG_LEN;
        let packet_without_tag = &srtp_packet[0..auth_tag_offset];
        let received_auth_tag = &srtp_packet[auth_tag_offset..];

        let header_len = self.get_rtp_header_length(packet_without_tag);
        let header = &packet_without_tag[0..header_len];
        let encrypted_payload = &packet_without_tag[header_len..];

        // extraer campos
        let seq = u16::from_be_bytes([header[2], header[3]]);
        let ssrc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);

        // estimar packet index (manejar ROC)
        let packet_index = self.estimate_index(seq);
        let roc = (packet_index >> 16) as u32;

        // VERIFICAR AUTH TAG PRIMERO (antes de descifrar)
        let computed_auth_tag = self.compute_auth_tag(packet_without_tag, roc)?;

        if !openssl::memcmp::eq(&computed_auth_tag[0..10], received_auth_tag) {
            let logger = Logger::new("SRTP", "rtp.log");
            logger.error(&format!("autenticacion fallida para paquete seq={}", seq));
            return Err(SrtpError::AuthenticationFailed);
        }

        // verificar replay
        if !self.check_replay(packet_index) {
            let logger = Logger::new("SRTP", "rtp.log");
            logger.error(&format!(
                "ataque de replay detectado, packet_index={}",
                packet_index
            ));
            return Err(SrtpError::ReplayDetected);
        }

        // generar mismo IV
        let iv = self.generate_iv(ssrc, packet_index);

        // descifrar payload (modo CTR: decrypt = encrypt)
        let decrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            encrypted_payload,
        )
        .map_err(|e| {
            let logger = Logger::new("SRTP", "rtp.log");
            logger.error(&format!("fallo en descifrado AES-CTR: {:?}", e));
            SrtpError::DecryptionFailed
        })?;

        // actualizar estado - SIEMPRE actualizar para mantener ROC sincronizado
        // la auth tag verificada prueba que este ROC es correcto
        let current_index = ((self.roc as u64) << 16) | (self.highest_seq as u64);
        if packet_index > current_index {
            // paquete mas nuevo visto - actualizar ROC y highest_seq
            self.roc = roc;
            self.highest_seq = seq;
        } else if roc == self.roc {
            // mismo ROC - actualizar highest_seq si este seq es mayor (con wraparound)
            let seq_diff = seq.wrapping_sub(self.highest_seq);
            if seq_diff < 32768 && seq_diff > 0 {
                // seq es mayor que highest_seq (considerando wraparound)
                self.highest_seq = seq;
            }
        }
        self.last_seq = seq;  // siempre actualizar last_seq al ultimo procesado
        self.update_replay_window(packet_index);

        // reconstruir paquete RTP
        let mut rtp_packet = Vec::with_capacity(header.len() + decrypted_payload.len());
        rtp_packet.extend_from_slice(header);
        rtp_packet.extend_from_slice(&decrypted_payload);

        Ok(rtp_packet)
    }

    // funciones auxiliares para derivar keys

    fn derive_session_keys(&mut self, ssrc: u32) {
        // derivar encryption key (label = 0x00)
        let enc_key = self.srtp_kdf(0x00, ssrc, 16);
        self.session_enc_key.copy_from_slice(&enc_key);

        // derivar authentication key (label = 0x01)
        let auth_key = self.srtp_kdf(0x01, ssrc, 20);
        self.session_auth_key.copy_from_slice(&auth_key);

        // derivar salt (label = 0x02)
        let salt = self.srtp_kdf(0x02, ssrc, 14);
        self.session_salt.copy_from_slice(&salt);
    }

    fn srtp_kdf(&self, label: u8, ssrc: u32, output_len: usize) -> Vec<u8> {
        // construir key_id (14 bytes)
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

        // generar output usando AES-CTR
        let plaintext = vec![0u8; output_len];
        encrypt(
            Cipher::aes_128_ctr(),
            &self.master_key,
            Some(&x),
            &plaintext,
        )
        .unwrap_or_else(|_| vec![0u8; output_len])
    }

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
            let ext_len = u16::from_be_bytes([rtp_packet[len + 2], rtp_packet[len + 3]]) as usize;
            len += 4 + (ext_len * 4);
        }

        len.min(rtp_packet.len())
    }

    fn update_roc(&mut self, seq: u16) {
        // detectar rollover del sequence number
        if seq < self.last_seq && (self.last_seq - seq) > 32768 {
            self.roc += 1;
        }
        self.last_seq = seq;
    }

    fn estimate_index(&self, seq: u16) -> u64 {
        let v = self.roc;
        let s = self.highest_seq;  // use highest_seq for estimation, not last_seq

        if s < 32768 {
            if (seq as i32 - s as i32) > 32768 {
                ((v.saturating_sub(1) as u64) << 16) | (seq as u64)
            } else {
                ((v as u64) << 16) | (seq as u64)
            }
        } else if (s as i32 - seq as i32) > 32768 {
            (((v + 1) as u64) << 16) | (seq as u64)
        } else {
            ((v as u64) << 16) | (seq as u64)
        }
    }

    fn generate_iv(&self, ssrc: u32, packet_index: u64) -> [u8; 16] {
        let mut iv = [0u8; 16];

        // comenzar con session salt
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
        let pkey =
            PKey::hmac(&self.session_auth_key).map_err(|_| SrtpError::AuthenticationFailed)?;

        let mut signer = Signer::new(MessageDigest::sha1(), &pkey)
            .map_err(|_| SrtpError::AuthenticationFailed)?;

        signer
            .update(data)
            .map_err(|_| SrtpError::AuthenticationFailed)?;
        signer
            .update(&roc.to_be_bytes())
            .map_err(|_| SrtpError::AuthenticationFailed)?;

        signer
            .sign_to_vec()
            .map_err(|_| SrtpError::AuthenticationFailed)
    }

    fn check_replay(&self, packet_index: u64) -> bool {
        const WINDOW_SIZE: u64 = 64;

        let current_max = ((self.roc as u64) << 16) | (self.last_seq as u64);

        if packet_index > current_max {
            return true; // paquete nuevo
        }

        let delta = current_max - packet_index;
        if delta >= WINDOW_SIZE {
            return false; // muy viejo
        }

        let bit = 1u64 << delta;
        (self.replay_window & bit) == 0 // no visto todavia
    }

    fn update_replay_window(&mut self, packet_index: u64) {
        const WINDOW_SIZE: u64 = 64;

        // calcular current_max despues de que ROC y last_seq han sido actualizados
        let current_max = ((self.roc as u64) << 16) | (self.last_seq as u64);

        if packet_index >= current_max {
            // paquete nuevo o igual - actualizar ventana
            let shift = packet_index.saturating_sub(current_max);
            if shift < WINDOW_SIZE {
                self.replay_window <<= shift;
                self.replay_window |= 1;
            } else {
                self.replay_window = 1;
            }
        } else {
            // paquete viejo dentro de la ventana - marcar como visto
            let delta = current_max - packet_index;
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
        // master keys simulados (normalmente vienen de DTLS)
        let master_key = [0xAB; 16];
        let master_salt = [0xCD; 14];
        let ssrc = 0x12345678;

        let mut sender_ctx = SrtpContext::new(master_key, master_salt, ssrc);
        let mut receiver_ctx = SrtpContext::new(master_key, master_salt, ssrc);

        // crear paquete RTP simple
        let mut rtp_packet = vec![
            0x80, 0x60, // V=2, PT=96
            0x00, 0x01, // Seq = 1
            0x00, 0x00, 0x00, 0x64, // Timestamp = 100
            0x12, 0x34, 0x56, 0x78, // SSRC
        ];
        rtp_packet.extend_from_slice(b"Hello SRTP!"); // payload

        // proteger (RTP -> SRTP)
        let srtp_packet = sender_ctx.protect(&rtp_packet).unwrap();

        // verificar que es mas largo (agrego auth tag)
        assert_eq!(srtp_packet.len(), rtp_packet.len() + 10);

        // desproteger (SRTP -> RTP)
        let recovered_rtp = receiver_ctx.unprotect(&srtp_packet).unwrap();

        // verificar que recuperamos el paquete original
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
            0x80, 0x60, 0x00, 0x01, 0x00, 0x00, 0x00, 0x64, 0x12, 0x34, 0x56, 0x78, 0x48, 0x65,
            0x6C, 0x6C, 0x6F, // "Hello"
        ];

        let mut srtp_packet = sender_ctx.protect(&rtp_packet).unwrap();

        // modificar un byte del payload cifrado
        srtp_packet[15] ^= 0xFF;

        // debe fallar la autenticacion
        let result = receiver_ctx.unprotect(&srtp_packet);
        assert!(matches!(result, Err(SrtpError::AuthenticationFailed)));
    }
}
