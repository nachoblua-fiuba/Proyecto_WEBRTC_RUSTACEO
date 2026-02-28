use crate::media_capture_and_processing::media_pipeline::{BidirectionalMediaPipeline, RtcpHandlerContext, RtcpMessage};
use super::frame_encoding::EncodedFrame;
use crate::logging::logger::Logger;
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
    pub(crate) fn track_received_packet(rtp_packet: &[u8], stats_tracker: &Arc<Mutex<RtcpStatsTracker>>) {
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
        _buf: &mut [u8],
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

    /// manejar un paquete RTCP individual
    pub(crate) fn handle_rtcp_packet(
        rtcp: &Rtcp,
        ctx: &RtcpHandlerContext,
    ) -> bool {
        let RtcpHandlerContext {
            stats_tracker, audio_stats_tracker, avsync,
            remote_video_ssrc, remote_audio_ssrc, pli_tx,
            local_ssrc, shutdown_lock
        } = ctx;

        let logger = Logger::new("BIDIR-RTCP", "media_call.log");
        if rtcp.es_sr() {
            // Extraemos sender info para A/V sync
            if let Some(ref sender_info) = rtcp.sender_info {
                let ssrc = rtcp.ssrc_emisor;
                
                // Update A/V sync mapping based on which stream sent this SR
                if ssrc == *remote_video_ssrc {
                    logger.info(&format!(
                        "Video SR recibido: NTP={}, RTP={}",
                        sender_info.ntp_timestamp, sender_info.rtp_timestamp
                    ));
                    if let Ok(mut tracker) = stats_tracker.lock() {
                        tracker.process_incoming_sr(rtcp);
                    }
                    // Updateamos video sync mapping
                    if let Ok(mut sync) = avsync.write() {
                        sync.update_video_mapping(
                            sender_info.ntp_timestamp,
                            sender_info.rtp_timestamp,
                        );
                    }
                } else if ssrc == *remote_audio_ssrc {
                    logger.info(&format!(
                        "Audio SR recibido: NTP={}, RTP={}",
                        sender_info.ntp_timestamp, sender_info.rtp_timestamp
                    ));
                    if let Ok(mut tracker) = audio_stats_tracker.lock() {
                        tracker.process_incoming_sr(rtcp);
                    }
                    // Updateamos audio sync mapping
                    if let Ok(mut sync) = avsync.write() {
                        sync.update_audio_mapping(
                            sender_info.ntp_timestamp,
                            sender_info.rtp_timestamp,
                        );
                    }
                } else {
                    logger.info(&format!(
                        "SR recibido de SSRC desconocido: {:08X} (expected video={:08X} or audio={:08X})",
                        ssrc, *remote_video_ssrc, *remote_audio_ssrc
                    ));
                }
            }
        } else if rtcp.es_rr() {
            logger.info("RR recibido");
            if let Ok(mut tracker) = stats_tracker.lock() {
                tracker.process_incoming_rr(rtcp);
            }
        } else if rtcp.es_pli() {
            if let Some(ssrc_media) = rtcp.ssrc_media && ssrc_media == *local_ssrc {
                    logger.info("PLI recibido para nuestro stream");
                    let _ = pli_tx.send(());
            }
        } else if rtcp.es_bye() {
            logger.info("BYE recibido");
            utils::trigger_shutdown(shutdown_lock);
            return true;
        }
        false
    }

}