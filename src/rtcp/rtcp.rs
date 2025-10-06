/// Representa el encabezado y el bloque de Reporte de Receptor RR de RTCP.
#[derive(Debug)]
pub struct ReporteReceptorRTCP {
    pub version: u8,
    pub padding: bool,
    pub count: u8,
    pub tipo_paquete: u8, 
    pub length: u16,
    pub ssrc_emisor: u32,
    pub ssrc_fuente: u32,
    pub fraccion_perdida: u8,
    pub total_perdido: u32,
}

impl ReporteReceptorRTCP {
    /// Crea un nuevo Reporte de Receptor (RR) de RTCP.
    pub fn nuevo(ssrc_emisor: u32, ssrc_fuente: u32, fraccion_perdida: u8) -> Self {
        ReporteReceptorRTCP {
            version: 2,
            padding: false,
            count: 1, 
            tipo_paquete: 201, 
            length: 7, 
            ssrc_emisor,
            ssrc_fuente,
            fraccion_perdida,
            total_perdido: 0,
        }
    }

    /// Serializa el paquete RR en un buffer de bytes
    pub fn a_bytes(&self) -> Vec<u8> {
        let mut buffer = Vec::with_capacity(28); 

        let mut byte0: u8 = (self.version << 6) | (self.count & 0x1F);
        if self.padding { byte0 |= 0x20; }
        buffer.push(byte0);

        buffer.push(self.tipo_paquete);

        buffer.push(((self.length >> 8) & 0xFF) as u8); 
        buffer.push((self.length & 0xFF) as u8);        
 
        buffer.push(((self.ssrc_emisor >> 24) & 0xFF) as u8);
        buffer.push(((self.ssrc_emisor >> 16) & 0xFF) as u8);
        buffer.push(((self.ssrc_emisor >> 8) & 0xFF) as u8);
        buffer.push((self.ssrc_emisor & 0xFF) as u8);

        buffer.push(((self.ssrc_fuente >> 24) & 0xFF) as u8);
        buffer.push(((self.ssrc_fuente >> 16) & 0xFF) as u8);
        buffer.push(((self.ssrc_fuente >> 8) & 0xFF) as u8);
        buffer.push((self.ssrc_fuente & 0xFF) as u8);

        buffer.push(self.fraccion_perdida);

        buffer.push(((self.total_perdido >> 16) & 0xFF) as u8);
        buffer.push(((self.total_perdido >> 8) & 0xFF) as u8);
        buffer.push((self.total_perdido & 0xFF) as u8);
        
        while buffer.len() < 28 {
            buffer.push(0);
        }

        buffer
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Función de prueba para verificar que el Reporte de Receptor RTCP se serialice correctamente
    #[test]
    fn test_rtcp_serializacion_basica() {
        let ssrc_emisor_prueba: u32 = 0x11112222;
        let ssrc_fuente_prueba: u32 = 0x33334444;
        let fraccion_perdida_prueba: u8 = 10;
        let total_perdido_prueba: u32 = 0x00010203; 

        let reporte = ReporteReceptorRTCP {
            version: 2,
            padding: false,
            count: 1, 
            tipo_paquete: 201,
            length: 7, 
            ssrc_emisor: ssrc_emisor_prueba,
            ssrc_fuente: ssrc_fuente_prueba,
            fraccion_perdida: fraccion_perdida_prueba,
            total_perdido: total_perdido_prueba,
        };

        let bytes = reporte.a_bytes(); 

        assert_eq!(bytes.len(), 28, "La longitud del paquete debe ser 28 bytes.");
        assert_eq!(bytes[0], 0x81, "Error en V P Count");
        assert_eq!(bytes[1], 0xC9, "Error en PT (201)");

        assert_eq!(bytes[2], 0x00, "Error en Length MSB");
        assert_eq!(bytes[3], 0x07, "Error en Length LSB");

        assert_eq!(bytes[4], 0x11, "Error en SSRC Emisor Byte 1");
        assert_eq!(bytes[7], 0x22, "Error en SSRC Emisor Byte 4");

        assert_eq!(bytes[8], 0x33, "Error en SSRC Fuente Byte 1");
        assert_eq!(bytes[11], 0x44, "Error en SSRC Fuente Byte 4");

        assert_eq!(bytes[12], 10, "Error en Fracción Perdida");
        assert_eq!(bytes[13], 0x01, "Error en Total Perdido Byte 1");
        assert_eq!(bytes[14], 0x02, "Error en Total Perdido Byte 2");
        assert_eq!(bytes[15], 0x03, "Error en Total Perdido Byte 3");
    }
}