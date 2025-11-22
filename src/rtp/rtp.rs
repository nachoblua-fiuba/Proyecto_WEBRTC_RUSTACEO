/// Representa el encabezado (Header) de un paquete RTP
#[derive(Debug)]
pub struct PaqueteRtp {
    pub version: u8,
    pub padding: bool,
    pub extension: bool,
    pub csrc_count: u8,
    pub marcador: bool,
    pub tipo_carga: u8,
    pub numero_secuencia: u16,
    pub marca_tiempo: u32,
    pub ssrc: u32,
    pub carga_util: Vec<u8>,
}

impl PaqueteRtp {
    /// Crea un nuevo paquete RTP.
    pub fn nuevo(secuencia: u16, marca_tiempo: u32, ssrc: u32, carga_util: &[u8]) -> Self {
        PaqueteRtp {
            version: 2,
            padding: false,
            extension: false,
            csrc_count: 0,
            marcador: false,
            tipo_carga: 96,
            numero_secuencia: secuencia,
            marca_tiempo,
            ssrc,
            carga_util: carga_util.to_vec(),
        }
    }
    /*
    Byte 0: V P X CC
    Byte 1: M PT
    Bytes 2 y 3: Número de secuencia (u16)
    Bytes 4 a 7: Marca de tiempo u32, se extraen de izquierda a derecha (Big Endian)
    Bytes 8 a 11: SSRC u32, se extraen los bytes de izquierda a derecha (Big Endian)
    */
    /// Serializa el paquete RTP en un buffer de bytes para el envío por la red,
    /// usando operaciones de bit-shifting para simular Big Endian.
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::new();

        let mut byte0: u8 = (self.version << 6) | (self.csrc_count & 0x0F);
        if self.padding {
            byte0 |= 0x20;
        }
        if self.extension {
            byte0 |= 0x10;
        }
        buffer.push(byte0);

        let byte1: u8 = (self.tipo_carga & 0x7F) | if self.marcador { 0x80 } else { 0x00 };
        buffer.push(byte1);
        buffer.push(((self.numero_secuencia >> 8) & 0xFF) as u8);
        buffer.push((self.numero_secuencia & 0xFF) as u8);

        buffer.push(((self.marca_tiempo >> 24) & 0xFF) as u8);
        buffer.push(((self.marca_tiempo >> 16) & 0xFF) as u8);
        buffer.push(((self.marca_tiempo >> 8) & 0xFF) as u8);
        buffer.push((self.marca_tiempo & 0xFF) as u8);

        buffer.push(((self.ssrc >> 24) & 0xFF) as u8);
        buffer.push(((self.ssrc >> 16) & 0xFF) as u8);
        buffer.push(((self.ssrc >> 8) & 0xFF) as u8);
        buffer.push((self.ssrc & 0xFF) as u8);

        for byte in &self.carga_util {
            buffer.push(*byte);
        }
        buffer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Función de prueba para verificar que el encabezado RTP se serialice correctamente
    #[test]
    fn test_rtp_serializacion_basica() {
        let ssrc_prueba: u32 = 0xAAAAAAAA;
        let secuencia_prueba: u16 = 0x1234;
        let marca_tiempo_prueba: u32 = 0xFEDCBA98;

        let carga_util_prueba: &[u8] = &[0x01, 0x02, 0x03, 0x04];

        let paquete = PaqueteRtp::nuevo(
            secuencia_prueba,
            marca_tiempo_prueba,
            ssrc_prueba,
            carga_util_prueba,
        );

        let bytes = paquete.a_bytes();

        assert_eq!(
            bytes.len(),
            16,
            "La longitud del paquete debe ser 16 bytes."
        );

        assert_eq!(bytes[0], 0x80, "Error en V P X CC");
        assert_eq!(bytes[1], 0x60, "Error en M PT");
        assert_eq!(bytes[2], 0x12, "Error en Secuencia MSB");
        assert_eq!(bytes[3], 0x34, "Error en Secuencia LSB");
        assert_eq!(bytes[4], 0xFE, "Error en Marca de Tiempo Byte 1");
        assert_eq!(bytes[7], 0x98, "Error en Marca de Tiempo Byte 4");
        assert_eq!(bytes[8], 0xAA, "Error en SSRC Byte 1");
        assert_eq!(bytes[11], 0xAA, "Error en SSRC Byte 4");

        assert_eq!(&bytes[12..], carga_util_prueba, "Error en Carga Útil");
    }
}
