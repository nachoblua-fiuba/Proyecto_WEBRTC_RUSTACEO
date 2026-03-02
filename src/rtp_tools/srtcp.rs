use openssl::hash::MessageDigest;
use openssl::pkey::PKey;
use openssl::sign::Signer;
use openssl::symm::{Cipher, encrypt};

use super::srtp::SrtpError;
use crate::logging::logger::Logger;

/// contexto srtcp para cifrar y descifrar paquetes rtcp
pub struct SrtcpContext {
    // master keys
    master_key: [u8; 16],
    master_salt: [u8; 14],

    // session keys
    session_enc_key: [u8; 16],
    session_auth_key: [u8; 20],
    session_salt: [u8; 14],

    // SRTCP usa un indice explicito en lugar de ROC
    srtcp_index: u32,
    replay_window: u64,
    highest_index: u32,
}

impl SrtcpContext {
    /// crea un nuevo contexto srtcp con las claves y ssrc especificados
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

    /// protege un paquete rtcp convirtiendolo en srtcp
    pub fn protect(&mut self, rtcp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        if rtcp_packet.len() < 8 {
            return Err(SrtpError::PacketTooShort);
        }

        // RTCP: primeros 8 bytes permanecen iguales
        let header = &rtcp_packet[0..8];
        let payload = &rtcp_packet[8..];

        // extraer SSRC (bytes 4-7)
        let ssrc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);

        // usar SRTCP index
        let srtcp_index = self.srtcp_index;
        self.srtcp_index += 1;

        // generar IV
        let iv = self.generate_iv(ssrc, srtcp_index);

        // cifrar payload
        let encrypted_payload = encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            payload,
        )
        .map_err(|e| {
            let logger = Logger::new("SRTCP", "rtp.log");
            logger.error(&format!("fallo en cifrado AES-CTR: {:?}", e));
            SrtpError::EncryptionFailed
        })?;

        // construir paquete SRTCP
        let mut srtcp_packet = Vec::new();
        srtcp_packet.extend_from_slice(header);
        srtcp_packet.extend_from_slice(&encrypted_payload);

        // agregar SRTCP index con E bit (bit 31 = 1 para encrypted)
        let index_with_e_bit = srtcp_index | 0x80000000;
        srtcp_packet.extend_from_slice(&index_with_e_bit.to_be_bytes());

        // calcular auth tag
        let auth_tag = self.compute_auth_tag(&srtcp_packet)?;
        srtcp_packet.extend_from_slice(&auth_tag[0..10]);

        Ok(srtcp_packet)
    }

    fn verify_auth_tag(
        &self,
        packet_without_tag: &[u8],
        received_auth_tag: &[u8],
        index_offset: usize,
    ) -> Result<(), SrtpError> {
        let computed_auth_tag = self.compute_auth_tag(packet_without_tag)?;
        if !openssl::memcmp::eq(&computed_auth_tag[0..10], received_auth_tag) {
            let logger = Logger::new("SRTCP", "rtp.log");
            logger.error(&format!(
                "autenticacion fallida para paquete RTCP index={}",
                index_offset
            ));
            return Err(SrtpError::AuthenticationFailed);
        }
        Ok(())
    }

    fn extract_and_validate_index(
        &self,
        srtcp_packet: &[u8],
        index_offset: usize,
    ) -> Result<u32, SrtpError> {
        let index_with_e = u32::from_be_bytes([
            srtcp_packet[index_offset],
            srtcp_packet[index_offset + 1],
            srtcp_packet[index_offset + 2],
            srtcp_packet[index_offset + 3],
        ]);
        let srtcp_index = index_with_e & 0x7FFFFFFF;

        if !self.check_replay(srtcp_index) {
            let logger = Logger::new("SRTCP", "rtp.log");
            logger.error(&format!(
                "ataque de replay detectado en RTCP, index={}",
                srtcp_index
            ));
            return Err(SrtpError::ReplayDetected);
        }
        Ok(srtcp_index)
    }

    fn decrypt_rtcp_payload(
        &self,
        encrypted_payload: &[u8],
        ssrc: u32,
        srtcp_index: u32,
    ) -> Result<Vec<u8>, SrtpError> {
        let iv = self.generate_iv(ssrc, srtcp_index);
        encrypt(
            Cipher::aes_128_ctr(),
            &self.session_enc_key,
            Some(&iv),
            encrypted_payload,
        )
        .map_err(|e| {
            let logger = Logger::new("SRTCP", "rtp.log");
            logger.error(&format!("fallo en descifrado AES-CTR: {:?}", e));
            SrtpError::DecryptionFailed
        })
    }

    /// desprotege un paquete SRTCP
    pub fn unprotect(&mut self, srtcp_packet: &[u8]) -> Result<Vec<u8>, SrtpError> {
        const AUTH_TAG_LEN: usize = 10;
        const INDEX_LEN: usize = 4;

        if srtcp_packet.len() < 8 + INDEX_LEN + AUTH_TAG_LEN {
            return Err(SrtpError::PacketTooShort);
        }

        let auth_tag_offset = srtcp_packet.len() - AUTH_TAG_LEN;
        let index_offset = auth_tag_offset - INDEX_LEN;
        let packet_without_tag = &srtcp_packet[0..auth_tag_offset];
        let received_auth_tag = &srtcp_packet[auth_tag_offset..];

        self.verify_auth_tag(packet_without_tag, received_auth_tag, index_offset)?;
        let srtcp_index = self.extract_and_validate_index(srtcp_packet, index_offset)?;

        let header = &srtcp_packet[0..8];
        let encrypted_payload = &srtcp_packet[8..index_offset];
        let ssrc = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);

        let decrypted_payload = self.decrypt_rtcp_payload(encrypted_payload, ssrc, srtcp_index)?;
        self.update_replay_window(srtcp_index);

        let mut rtcp_packet = Vec::new();
        rtcp_packet.extend_from_slice(header);
        rtcp_packet.extend_from_slice(&decrypted_payload);
        Ok(rtcp_packet)
    }

    fn derive_session_keys(&mut self, ssrc: u32) {
        // labels diferentes a SRTP (0x03, 0x04, 0x05 vs 0x00, 0x01, 0x02)
        let enc_key = self.srtcp_kdf(0x03, ssrc, 16);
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
            &plaintext,
        )
        .unwrap_or_else(|_| vec![0u8; output_len])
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
        let pkey =
            PKey::hmac(&self.session_auth_key).map_err(|_| SrtpError::AuthenticationFailed)?;

        let mut signer = Signer::new(MessageDigest::sha1(), &pkey)
            .map_err(|_| SrtpError::AuthenticationFailed)?;

        signer
            .update(data)
            .map_err(|_| SrtpError::AuthenticationFailed)?;

        signer
            .sign_to_vec()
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
