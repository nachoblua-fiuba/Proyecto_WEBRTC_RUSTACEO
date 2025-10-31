/// Errores posibles al procesar paquetes RTCP
#[derive(Debug, Clone, PartialEq)]
pub enum RtcpError {
    BufferCorto,
    TipoIncorrecto,
}

impl std::fmt::Display for RtcpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RtcpError::BufferCorto => write!(f, "Buffer demasiado corto para ser un paquete RTCP válido"),
            RtcpError::TipoIncorrecto => write!(f, "Tipo de paquete RTCP no soportado"),
        }
    }
}

impl std::error::Error for RtcpError {}

/// Tipos de paquetes RTCP soportados
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RtcpPacketType {
    Bye = 203,      // BYE
    Psfb = 206,     // Payload-Specific Feedback (usado para PLI)
}

/// Representa un paquete RTCP que puede ser BYE o PLI
#[derive(Debug)]
pub struct Rtcp {
    pub version: u8,      // Siempre 2
    pub padding: bool,    // Bit de padding
    pub count: u8,        // Para BYE: número de SSRC; Para PLI (FMT): siempre 1
    pub tipo_paquete: u8, // 203 (BYE) o 206 (PSFB)
    pub length: u16,      // Longitud del paquete en palabras de 32 bits - 1
    pub ssrc_emisor: u32, // SSRC del peer que envía el paquete
    
    // Campos específicos de BYE
    pub razon: Option<String>, // Mensaje de finalización opcional (solo BYE)
    
    // Campos específicos de PLI
    pub ssrc_media: Option<u32>, // SSRC de la fuente de media (solo PLI)
}

impl Rtcp {
    /// Crea un nuevo paquete BYE (PT=203).
    pub fn nuevo_bye(ssrc_emisor: u32, razon_msg: Option<String>) -> Self {
        let mut total_bytes: u16 = 8;
        let razon_msg_bytes: Vec<u8> = razon_msg.as_ref().map_or(Vec::new(), |s| s.as_bytes().to_vec());
        let razon_len = razon_msg_bytes.len() as u16;

        if razon_len > 0 {
            let payload_len = 1 + razon_len;
            let payload_con_padding = (payload_len + 3) / 4 * 4;
            total_bytes += payload_con_padding;
        }

        let length_palabras = total_bytes / 4; 
        
        Rtcp {
            version: 2,
            padding: false,
            count: 1,
            tipo_paquete: 203,
            length: length_palabras - 1, 
            ssrc_emisor,
            razon: razon_msg,
            ssrc_media: None,
        }
    }

    /// Crea un nuevo paquete PLI (Picture Loss Indication).
    /// PLI es un mensaje PSFB (PT=206) con FMT=1
    /// Estructura: 12 bytes fijos
    /// - Header común RTCP (4 bytes)
    /// - SSRC del emisor (4 bytes) - quien solicita el keyframe
    /// - SSRC de la fuente media (4 bytes) - de quien se solicita el keyframe
    pub fn nuevo_pli(ssrc_emisor: u32, ssrc_media: u32) -> Self {
        Rtcp {
            version: 2,
            padding: false,
            count: 1,           // FMT=1 para PLI
            tipo_paquete: 206,  // PSFB
            length: 2,          // 12 bytes = 3 palabras - 1 = 2
            ssrc_emisor,
            razon: None,
            ssrc_media: Some(ssrc_media),
        }
    }

    /// Serializa el paquete en un buffer de bytes
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();

        // Byte 0: V(2bits) | P(1bit) | Count/FMT(5bits)
        let byte0: u8 = (self.version << 6) | ((self.padding as u8) << 5) | (self.count & 0x1F);
        buffer.push(byte0);

        // Byte 1: Tipo de paquete
        buffer.push(self.tipo_paquete);

        // Bytes 2-3: Length
        buffer.push(((self.length >> 8) & 0xFF) as u8);
        buffer.push((self.length & 0xFF) as u8);

        // Bytes 4-7: SSRC del emisor
        buffer.extend_from_slice(&self.ssrc_emisor.to_be_bytes());

        match self.tipo_paquete {
            203 => {
                // BYE: agregar razón si existe
                if let Some(razon) = &self.razon {
                    let bytes_razon = razon.as_bytes();
                    buffer.push(bytes_razon.len() as u8); 
                    buffer.extend_from_slice(bytes_razon);
                    
                    // Padding a múltiplo de 4 bytes
                    while buffer.len() % 4 != 0 {
                        buffer.push(0);
                    }
                }
            }
            206 => {
                // PLI: agregar SSRC de media
                if let Some(ssrc_media) = self.ssrc_media {
                    buffer.extend_from_slice(&ssrc_media.to_be_bytes());
                }
            }
            _ => {}
        }
        
        buffer
    }

    /// Deserializa un paquete RTCP desde un buffer de bytes
    pub fn desde_bytes(buffer: &[u8]) -> Result<Self, RtcpError> {
        if buffer.len() < 8 {
            return Err(RtcpError::BufferCorto);
        }

        let version = (buffer[0] >> 6) & 0x03;
        let padding = ((buffer[0] >> 5) & 0x01) == 1;
        let count = buffer[0] & 0x1F;
        let tipo_paquete = buffer[1];
        let length = u16::from_be_bytes([buffer[2], buffer[3]]);
        let ssrc_emisor = u32::from_be_bytes([buffer[4], buffer[5], buffer[6], buffer[7]]);

        let mut razon: Option<String> = None;
        let mut ssrc_media: Option<u32> = None;

        match tipo_paquete {
            203 => {
                // Parsear BYE
                let mut offset = 8;
                if offset < buffer.len() {
                    let razon_len_byte = buffer[offset] as usize;
                    offset += 1;
                    if offset + razon_len_byte <= buffer.len() {
                        let razon_bytes = &buffer[offset..offset + razon_len_byte];
                        razon = Some(String::from_utf8_lossy(razon_bytes).into_owned());
                    }
                }
            }
            206 => {
                // Parsear PLI (PSFB con FMT=1)
                if count == 1 && buffer.len() >= 12 {
                    ssrc_media = Some(u32::from_be_bytes([
                        buffer[8], buffer[9], buffer[10], buffer[11]
                    ]));
                }
            }
            _ => {
                // Tipo de paquete no soportado
                return Err(RtcpError::TipoIncorrecto);
            }
        }

        Ok(Rtcp {
            version,
            padding,
            count,
            tipo_paquete,
            length,
            ssrc_emisor,
            razon,
            ssrc_media,
        })
    }

    /// Verifica si es un paquete BYE
    pub fn es_bye(&self) -> bool {
        self.tipo_paquete == 203
    }

    /// Verifica si es un paquete PLI
    pub fn es_pli(&self) -> bool {
        self.tipo_paquete == 206 && self.count == 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========== Tests BYE ==========
    
    #[test]
    fn test_rtcp_nuevo_bye_sin_razon() {
        let rtcp = Rtcp::nuevo_bye(0x12345678, None);
        
        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.length, 1); 
        assert_eq!(rtcp.ssrc_emisor, 0x12345678);
        assert_eq!(rtcp.razon, None);
        assert!(rtcp.es_bye());
        assert!(!rtcp.es_pli());
    }

    #[test]
    fn test_rtcp_nuevo_bye_con_razon() {
        let razon = Some("Call ended".to_string());
        let rtcp = Rtcp::nuevo_bye(0xABCDEF01, razon.clone());
        
        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.razon, razon);
        assert!(rtcp.es_bye());
    }

    // ========== Tests PLI ==========

    #[test]
    fn test_rtcp_nuevo_pli() {
        let rtcp = Rtcp::nuevo_pli(0x11111111, 0x22222222);
        
        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.padding, false);
        assert_eq!(rtcp.count, 1); // FMT=1 para PLI
        assert_eq!(rtcp.tipo_paquete, 206);
        assert_eq!(rtcp.length, 2); // 12 bytes = 3 palabras - 1
        assert_eq!(rtcp.ssrc_emisor, 0x11111111);
        assert_eq!(rtcp.ssrc_media, Some(0x22222222));
        assert_eq!(rtcp.razon, None);
        assert!(rtcp.es_pli());
        assert!(!rtcp.es_bye());
    }

    #[test]
    fn test_pli_serializacion() {
        let rtcp = Rtcp::nuevo_pli(0xDEADBEEF, 0xCAFEBABE);
        let bytes = rtcp.a_bytes();
        
        // Verificar longitud: 12 bytes
        assert_eq!(bytes.len(), 12);
        
        // Verificar header
        assert_eq!(bytes[0], 0x81); // V=2, P=0, FMT=1
        assert_eq!(bytes[1], 206);  // PT=206 (PSFB)
        assert_eq!(bytes[2], 0x00); // Length high byte
        assert_eq!(bytes[3], 0x02); // Length low byte (2)
        
        // Verificar SSRC emisor
        assert_eq!(&bytes[4..8], &[0xDE, 0xAD, 0xBE, 0xEF]);
        
        // Verificar SSRC media
        assert_eq!(&bytes[8..12], &[0xCA, 0xFE, 0xBA, 0xBE]);
    }

    #[test]
    fn test_pli_deserializacion() {
        // Paquete PLI válido
        let pli_bytes: [u8; 12] = [
            0x81, 0xCE, 0x00, 0x02, // Header: V=2, P=0, FMT=1, PT=206, Length=2
            0x12, 0x34, 0x56, 0x78, // SSRC emisor
            0xAB, 0xCD, 0xEF, 0x01, // SSRC media
        ];
        
        let rtcp = Rtcp::desde_bytes(&pli_bytes)
            .expect("Deserialización de PLI debe ser exitosa");
        
        assert_eq!(rtcp.version, 2);
        assert_eq!(rtcp.count, 1);
        assert_eq!(rtcp.tipo_paquete, 206);
        assert_eq!(rtcp.length, 2);
        assert_eq!(rtcp.ssrc_emisor, 0x12345678);
        assert_eq!(rtcp.ssrc_media, Some(0xABCDEF01));
        assert!(rtcp.es_pli());
    }

    #[test]
    fn test_pli_round_trip() {
        let rtcp_original = Rtcp::nuevo_pli(0xAAAAAAAA, 0xBBBBBBBB);
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Round trip debe ser exitoso");
        
        assert_eq!(rtcp_original.version, rtcp_deserializado.version);
        assert_eq!(rtcp_original.count, rtcp_deserializado.count);
        assert_eq!(rtcp_original.tipo_paquete, rtcp_deserializado.tipo_paquete);
        assert_eq!(rtcp_original.length, rtcp_deserializado.length);
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.ssrc_media, rtcp_deserializado.ssrc_media);
    }

    #[test]
    fn test_bye_round_trip() {
        let rtcp_original = Rtcp::nuevo_bye(0xDEADBEEF, Some("Test".to_string()));
        let bytes = rtcp_original.a_bytes();
        let rtcp_deserializado = Rtcp::desde_bytes(&bytes)
            .expect("Round trip BYE debe ser exitoso");
        
        assert_eq!(rtcp_original.ssrc_emisor, rtcp_deserializado.ssrc_emisor);
        assert_eq!(rtcp_original.razon, rtcp_deserializado.razon);
        assert!(rtcp_deserializado.es_bye());
    }
}

mod deserialization_tests {
    use super::*;

    const BYE_PAQUETE_MINIMO: [u8; 8] = [
        0x81, 0xCB, 0x00, 0x01, 
        0xDE, 0xAD, 0xBE, 0xEF
    ]; 

    const BYE_PAQUETE_RAZON: [u8; 12] = [
        0x81, 0xCB, 0x00, 0x02, 
        0x11, 0x22, 0x33, 0x44, 
        0x03, 
        b'B', b'y', b'e', 
    ];

    #[test]
    fn test_rtcp_deserialize_bye_sin_razon() {
        let rtcp = Rtcp::desde_bytes(&BYE_PAQUETE_MINIMO)
            .expect("La deserialización del BYE mínimo debe ser exitosa");
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.ssrc_emisor, 0xDEADBEEF);
        assert_eq!(rtcp.razon, None);
        assert!(rtcp.es_bye());
    }

    #[test]
    fn test_rtcp_deserialize_bye_con_razon() {
        let rtcp = Rtcp::desde_bytes(&BYE_PAQUETE_RAZON)
            .expect("La deserialización del BYE con razón debe ser exitosa");
        assert_eq!(rtcp.tipo_paquete, 203);
        assert_eq!(rtcp.ssrc_emisor, 0x11223344);
        assert_eq!(rtcp.razon, Some("Bye".to_string()));
    }

    #[test]
    fn test_rtcp_deserialize_buffer_corto() {
        let result = Rtcp::desde_bytes(&BYE_PAQUETE_MINIMO[..7]);
        assert!(result.is_err());
    }
}