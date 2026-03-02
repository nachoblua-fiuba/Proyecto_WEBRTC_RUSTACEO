use super::frame_encoding::EncodedFrame;
use crate::logging::logger::Logger;
use crate::media_capture_and_processing::avsync::SharedAVSync;
use crate::media_capture_and_processing::media_pipeline::{
    BidirectionalMediaPipeline, RtcpHandlerContext, RtcpMessage,
};
use crate::media_capture_and_processing::utils::{self, BorrowedBuffer};
use crate::rtp_tools::h264rtp_packetizer::H264RtpPacketizer;
use crate::rtp_tools::rtcp::Rtcp;
use crate::rtp_tools::rtcp_stats::RtcpStatsTracker;
use crate::rtp_tools::srtcp::SrtcpContext;
use crate::rtp_tools::srtp::SrtpContext;

use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};

impl BidirectionalMediaPipeline {
    /// paquetizar y enviar un frame codificado como paquetes RTP
    pub(crate) fn send_rtp_packets(
        encoded_frame: &EncodedFrame,
        timestamp: u32,
        packetizer: &mut H264RtpPacketizer,
        srtp_send: &mut SrtpContext,
        socket_tx: &Sender<Vec<u8>>,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
    ) {
        let rtp_packets = packetizer.packetize(&encoded_frame.data, timestamp);

        for rtp_packet in &rtp_packets {
            let packet_size = rtp_packet.len();

            match srtp_send.protect(rtp_packet) {
                Ok(srtp_packet) => {
                    socket_tx.send(srtp_packet).ok();

                    if let Ok(mut tracker) = stats_tracker.lock() {
                        tracker.record_sent_packet(timestamp, packet_size);
                    }
                }
                Err(e) => {
                    let logger = Logger::new("BIDIR-SENDING", "media_call.log");
                    logger.error(&format!("fallo al proteger paquete: {:?}", e));
                }
            }
        }
    }

    /// parsear header RTP y trackear paquete recibido para las stats RTCP
    pub(crate) fn track_received_packet(
        rtp_packet: &[u8],
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
    ) {
        if rtp_packet.len() < 12 {
            return;
        }

        let seq = u16::from_be_bytes([rtp_packet[2], rtp_packet[3]]);
        let timestamp =
            u32::from_be_bytes([rtp_packet[4], rtp_packet[5], rtp_packet[6], rtp_packet[7]]);

        if let Ok(mut tracker) = stats_tracker.lock() {
            tracker.record_received_packet(seq, timestamp);
        }
    }

    /// procesar mensajes RTCP internos de otros threads
    pub(crate) fn process_rtcp_messages(
        rtcp_msg_rx: &Receiver<RtcpMessage>,
        pending_pli: &mut bool,
        current_timestamp: &mut u32,
    ) {
        while let Ok(msg) = rtcp_msg_rx.try_recv() {
            match msg {
                RtcpMessage::RequestPli => *pending_pli = true,
                RtcpMessage::SentRtpPacket { timestamp, .. } => *current_timestamp = timestamp,
            }
        }
    }

    /// enviar paquete PLI (Picture Loss Indication)
    pub(crate) fn send_pli(
        socket_tx: &Sender<Vec<u8>>,
        local_ssrc: u32,
        remote_ssrc: u32,
        srtcp_send: &mut SrtcpContext,
    ) {
        let pli = Rtcp::nuevo_pli(local_ssrc, remote_ssrc);
        if let Ok(srtcp_bytes) = srtcp_send.protect(&pli.a_bytes()) {
            let _ = socket_tx.send(srtcp_bytes);
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("PLI enviado a {:08X}", remote_ssrc));
        }
    }

    /// enviar SR (Sender Report) con bloque RR
    pub(crate) fn send_sr(
        socket_tx: &Sender<Vec<u8>>,
        _current_timestamp: u32,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        srtcp_send: &mut SrtcpContext,
    ) {
        if let Ok(mut tracker) = stats_tracker.lock() {
            let sr = tracker.generate_sr_auto();

            if let Ok(srtcp_bytes) = srtcp_send.protect(&sr.a_bytes()) {
                let _ = socket_tx.send(srtcp_bytes);
                if let Some(ref si) = sr.sender_info {
                    let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                    logger.info(&format!(
                        "SR enviado: rtp_ts={}, {} paquetes enviados, {} octetos | RR: recibidos={}, perdidos={}, jitter={}",
                        si.rtp_timestamp,
                        si.packet_count,
                        si.octet_count,
                        tracker.receiver_stats.packets_received,
                        tracker.receiver_stats.cumulative_lost(),
                        tracker.receiver_stats.jitter as u32
                    ));
                }
            }
        }
    }

    /// enviar paquete BYE
    pub(crate) fn send_bye(
        socket_tx: &Sender<Vec<u8>>,
        local_ssrc: u32,
        srtcp_send: &mut SrtcpContext,
    ) {
        let bye = Rtcp::nuevo_bye(local_ssrc, Some("conexion cerrada".to_string()));
        if let Ok(srtcp_bytes) = srtcp_send.protect(&bye.a_bytes()) {
            let _ = socket_tx.send(srtcp_bytes);
        }
    }

    /// loguear reporte de estadisticas
    pub(crate) fn log_stats_report(stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
        if let Ok(tracker) = stats_tracker.lock() {
            let stats = tracker.snapshot_and_report();
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("reporte de estadisticas VIDEO:\n{}", stats));
        }
    }

    /// loguear reporte de estadisticas de audio
    pub(crate) fn log_audio_stats_report(audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
        if let Ok(tracker) = audio_stats_tracker.lock() {
            let stats = tracker.snapshot_and_report();
            let logger = Logger::new("BIDIR-RTCP", "media_call.log");
            logger.info(&format!("reporte de estadisticas AUDIO:\n{}", stats));
        }
    }

    /// enviar SR (Sender Report) de audio
    pub(crate) fn send_audio_sr(
        socket_tx: &Sender<Vec<u8>>,
        audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        srtcp_send_audio: &mut SrtcpContext,
    ) {
        if let Ok(mut tracker) = audio_stats_tracker.lock() {
            let sr = tracker.generate_sr_auto();

            if let Ok(srtcp_bytes) = srtcp_send_audio.protect(&sr.a_bytes()) {
                let _ = socket_tx.send(srtcp_bytes);
                if let Some(ref si) = sr.sender_info {
                    let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                    logger.info(&format!(
                        "AUDIO SR enviado: rtp_ts={}, {} paquetes enviados, {} octetos | RR: recibidos={}, perdidos={}, jitter={}",
                        si.rtp_timestamp,
                        si.packet_count,
                        si.octet_count,
                        tracker.receiver_stats.packets_received,
                        tracker.receiver_stats.cumulative_lost(),
                        tracker.receiver_stats.jitter as u32
                    ));
                }
            }
        }
    }

    /// recibir y manejar paquetes RTCP entrantes
    pub(crate) fn receive_and_handle_rtcp(
        socket_rx: &Receiver<BorrowedBuffer>,
        srtcp_recv: &mut SrtcpContext,
        srtcp_recv_audio: &mut SrtcpContext,
        ctx: &RtcpHandlerContext,
    ) -> bool {
        match socket_rx.try_recv() {
            Ok(buf) => {
                let rtcp_bytes = match srtcp_recv.unprotect(buf.get_data()) {
                    Ok(b) => b,
                    Err(_) => {
                        match srtcp_recv_audio.unprotect(buf.get_data()) {
                            Ok(b) => b,
                            Err(_) => return false, // ambos fallaron, descartamos paquete
                        }
                    }
                };

                match Rtcp::desde_bytes(&rtcp_bytes) {
                    Ok(rtcp) => Self::handle_rtcp_packet(&rtcp, ctx),
                    Err(e) => {
                        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
                        logger.error(&format!("fallo al parsear RTCP: {}", e));
                        false
                    }
                }
            }
            Err(TryRecvError::Empty) => false,
            Err(TryRecvError::Disconnected) => true,
        }
    }

    /// Procesa un SR de video: actualiza stats y A/V sync mapping
    fn handle_video_sr(
        rtcp: &Rtcp,
        sender_info: &crate::rtp_tools::rtcp::SenderInfo,
        stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        avsync: &SharedAVSync,
        logger: &Logger,
    ) {
        logger.info(&format!(
            "Video SR recibido: NTP={}, RTP={}",
            sender_info.ntp_timestamp, sender_info.rtp_timestamp
        ));
        if let Ok(mut tracker) = stats_tracker.lock() {
            tracker.process_incoming_sr(rtcp);
        }
        if let Ok(mut sync) = avsync.write() {
            sync.update_video_mapping(sender_info.ntp_timestamp, sender_info.rtp_timestamp);
        }
    }

    /// Procesa un SR de audio: actualiza stats y A/V sync mapping
    fn handle_audio_sr(
        rtcp: &Rtcp,
        sender_info: &crate::rtp_tools::rtcp::SenderInfo,
        audio_stats_tracker: &Arc<Mutex<RtcpStatsTracker>>,
        avsync: &SharedAVSync,
        logger: &Logger,
    ) {
        logger.info(&format!(
            "Audio SR recibido: NTP={}, RTP={}",
            sender_info.ntp_timestamp, sender_info.rtp_timestamp
        ));
        if let Ok(mut tracker) = audio_stats_tracker.lock() {
            tracker.process_incoming_sr(rtcp);
        }
        if let Ok(mut sync) = avsync.write() {
            sync.update_audio_mapping(sender_info.ntp_timestamp, sender_info.rtp_timestamp);
        }
    }

    /// Procesa un paquete SR entrante
    fn handle_sr(rtcp: &Rtcp, ctx: &RtcpHandlerContext, logger: &Logger) {
        if let Some(ref sender_info) = rtcp.sender_info {
            let ssrc = rtcp.ssrc_emisor;

            if ssrc == ctx.remote_video_ssrc {
                Self::handle_video_sr(rtcp, sender_info, ctx.stats_tracker, ctx.avsync, logger);
            } else if ssrc == ctx.remote_audio_ssrc {
                Self::handle_audio_sr(
                    rtcp,
                    sender_info,
                    ctx.audio_stats_tracker,
                    ctx.avsync,
                    logger,
                );
            } else {
                logger.info(&format!(
                    "SR recibido de SSRC desconocido: {:08X} (expected video={:08X} or audio={:08X})",
                    ssrc, ctx.remote_video_ssrc, ctx.remote_audio_ssrc
                ));
            }
        }
    }

    /// manejar un paquete RTCP individual
    pub(crate) fn handle_rtcp_packet(rtcp: &Rtcp, ctx: &RtcpHandlerContext) -> bool {
        let logger = Logger::new("BIDIR-RTCP", "media_call.log");

        if rtcp.es_sr() {
            Self::handle_sr(rtcp, ctx, &logger);
        } else if rtcp.es_rr() {
            logger.info("RR recibido");
            if let Ok(mut tracker) = ctx.stats_tracker.lock() {
                tracker.process_incoming_rr(rtcp);
            }
        } else if rtcp.es_pli() {
            if let Some(ssrc_media) = rtcp.ssrc_media
                && ssrc_media == ctx.local_ssrc
            {
                logger.info("PLI recibido para nuestro stream");
                let _ = ctx.pli_tx.send(());
            }
        } else if rtcp.es_bye() {
            logger.info("BYE recibido");
            utils::trigger_shutdown(ctx.shutdown_lock);
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// crea un paquete RTP minimo con seq y timestamp especificados
    fn create_rtp_packet(seq: u16, timestamp: u32) -> Vec<u8> {
        let mut packet = vec![0u8; 12]; // header RTP minimo de 12 bytes
        // Byte 0: V=2, P=0, X=0, CC=0 -> 0x80
        packet[0] = 0x80;
        // Byte 1: M=0, PT=96 -> 0x60
        packet[1] = 0x60;
        // Bytes 2-3: sequence number (big endian)
        packet[2] = (seq >> 8) as u8;
        packet[3] = seq as u8;
        // Bytes 4-7: timestamp (big endian)
        packet[4] = (timestamp >> 24) as u8;
        packet[5] = (timestamp >> 16) as u8;
        packet[6] = (timestamp >> 8) as u8;
        packet[7] = timestamp as u8;
        // Bytes 8-11: SSRC (can be any value for these tests)
        packet[8..12].copy_from_slice(&[0x12, 0x34, 0x56, 0x78]);
        packet
    }

    #[test]
    fn test_track_received_packet_parses_correctly() {
        let stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            0x11111111, // local_ssrc
            0x22222222, // remote_ssrc
            None,
        )));

        let seq: u16 = 1234;
        let timestamp: u32 = 90000;
        let rtp_packet = create_rtp_packet(seq, timestamp);

        BidirectionalMediaPipeline::track_received_packet(&rtp_packet, &stats_tracker);

        let tracker = stats_tracker.lock().unwrap();
        assert_eq!(tracker.receiver_stats.packets_received, 1);
        assert_eq!(tracker.receiver_stats.highest_seq, seq as u32);
    }

    #[test]
    fn test_track_received_packet_ignores_short_packets() {
        let stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            0x11111111, 0x22222222, None,
        )));

        // Paquete demasiado corto (< 12 bytes)
        let short_packet = vec![0u8; 8];

        BidirectionalMediaPipeline::track_received_packet(&short_packet, &stats_tracker);

        let tracker = stats_tracker.lock().unwrap();
        // No deberia haber registrado nada
        assert_eq!(tracker.receiver_stats.packets_received, 0);
    }

    #[test]
    fn test_track_received_packet_multiple_packets() {
        let stats_tracker = Arc::new(Mutex::new(RtcpStatsTracker::new(
            0x11111111, 0x22222222, None,
        )));

        // Enviar varios paquetes en secuencia
        for i in 0..5 {
            let rtp_packet = create_rtp_packet(100 + i, 90000 + (i as u32 * 3000));
            BidirectionalMediaPipeline::track_received_packet(&rtp_packet, &stats_tracker);
        }

        let tracker = stats_tracker.lock().unwrap();
        assert_eq!(tracker.receiver_stats.packets_received, 5);
        assert_eq!(tracker.receiver_stats.highest_seq, 104);
    }

    #[test]
    fn test_process_rtcp_messages_request_pli() {
        let (tx, rx) = mpsc::channel::<RtcpMessage>();
        let mut pending_pli = false;
        let mut current_timestamp = 0u32;

        tx.send(RtcpMessage::RequestPli).unwrap();

        BidirectionalMediaPipeline::process_rtcp_messages(
            &rx,
            &mut pending_pli,
            &mut current_timestamp,
        );

        assert!(pending_pli);
        assert_eq!(current_timestamp, 0); // no deberia cambiar
    }

    #[test]
    fn test_process_rtcp_messages_sent_rtp_packet() {
        let (tx, rx) = mpsc::channel::<RtcpMessage>();
        let mut pending_pli = false;
        let mut current_timestamp = 0u32;

        tx.send(RtcpMessage::SentRtpPacket {
            timestamp: 180000,
            payload_size: 1024,
        })
        .unwrap();

        BidirectionalMediaPipeline::process_rtcp_messages(
            &rx,
            &mut pending_pli,
            &mut current_timestamp,
        );

        assert!(!pending_pli);
        assert_eq!(current_timestamp, 180000);
    }

    #[test]
    fn test_process_rtcp_messages_multiple_messages() {
        let (tx, rx) = mpsc::channel::<RtcpMessage>();
        let mut pending_pli = false;
        let mut current_timestamp = 0u32;

        // Enviar varios mensajes
        tx.send(RtcpMessage::SentRtpPacket {
            timestamp: 90000,
            payload_size: 512,
        })
        .unwrap();
        tx.send(RtcpMessage::RequestPli).unwrap();
        tx.send(RtcpMessage::SentRtpPacket {
            timestamp: 180000,
            payload_size: 1024,
        })
        .unwrap();

        BidirectionalMediaPipeline::process_rtcp_messages(
            &rx,
            &mut pending_pli,
            &mut current_timestamp,
        );

        assert!(pending_pli);
        assert_eq!(current_timestamp, 180000); // ultimo timestamp
    }

    #[test]
    fn test_process_rtcp_messages_empty_channel() {
        let (_tx, rx) = mpsc::channel::<RtcpMessage>();
        let mut pending_pli = false;
        let mut current_timestamp = 12345u32;

        // Canal vacio, no deberia cambiar nada
        BidirectionalMediaPipeline::process_rtcp_messages(
            &rx,
            &mut pending_pli,
            &mut current_timestamp,
        );

        assert!(!pending_pli);
        assert_eq!(current_timestamp, 12345);
    }
}
