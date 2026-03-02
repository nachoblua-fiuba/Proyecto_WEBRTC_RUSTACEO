use crate::rtp_tools::rtp::RtpHeader;

/// empaquetador de audio opus en paquetes rtp
pub struct OpusRtpPacketizer {
    payload_type: u8,
    sequence_number: u16,
    ssrc: u32,
    timestamp: u32,
}

impl OpusRtpPacketizer {
    /// crea un nuevo packetizer con tipo de payload y ssrc
    pub fn new(payload_type: u8, ssrc: u32) -> Self {
        // Inicializamos secuencia y timestamp en 0 (o podrían ser aleatorios)
        Self {
            payload_type,
            sequence_number: 0,
            ssrc,
            timestamp: 0,
        }
    }

    /// Empaqueta un frame de Opus en un paquete RTP.
    ///
    /// IMPORTANTE: Incrementa el timestamp en 480 unidades.
    /// Esto asume frames de 10ms a 48000Hz (48000 * 0.010 = 480 samples).
    pub fn packetize(&mut self, opus_data: &[u8]) -> Vec<u8> {
        let header = RtpHeader {
            version: 2,
            padding: false,
            extension: false,
            // En audio, el bit Marker suele indicar el inicio de una ráfaga de voz (talk-spurt).
            // Para transmisión continua, true o false funciona, pero true ayuda a algunos decoders a sincronizar.
            marker: true,
            payload_type: self.payload_type,
            sequence_number: self.sequence_number,
            timestamp: self.timestamp,
            ssrc: self.ssrc,
        };

        // 1. Incrementar número de secuencia
        self.sequence_number = self.sequence_number.wrapping_add(1);

        // 2. Incrementar Timestamp
        // Como tu AudioManager usa un buffer de 480 samples (10ms),
        // el timestamp RTP debe avanzar exactamente esa cantidad.
        self.timestamp = self.timestamp.wrapping_add(480);

        // 3. Serializar
        let mut packet = header.to_bytes().to_vec();
        packet.extend_from_slice(opus_data);

        packet
    }
}
