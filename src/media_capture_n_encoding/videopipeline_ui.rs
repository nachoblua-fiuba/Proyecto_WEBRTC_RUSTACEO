// use super::framergb8::FrameRgb8;

// use crate::ice_stun::IceTransport;
// use crate::media_capture_n_encoding::videopipeline::{
//     decoding_loop, receiving_loop, rtcp_sender_loop,
// };
// use crate::rtp::rtcp::Rtcp;

// use std::sync::mpsc::{self, Receiver, Sender};
// use std::thread;

// // use crate::media_capture_n_encoding::mediaerror::MediaError;

// // pub fn main_thread_receiver_with_ui(
// //     rtp_transport: IceTransport,
// //     rtcp_transport: IceTransport,
// //     ssrc_sender: u32,
// //     ssrc_receiver: u32,
// //     ui_sender: Sender<FrameRgb8>,
// // ) -> Result<(), MediaError> {
// //     let sender_rtcp_addr = *rtcp_transport.remote_addr();

//     let rtp_socket = rtp_transport
//         .socket()
//         .try_clone()
//         .map_err(|_| MediaError::SocketError("Failed to clone RTP socket".to_string()))?;
//     let rtcp_socket = rtcp_transport
//         .socket()
//         .try_clone()
//         .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;

//     let pli_packet = Rtcp::nuevo_pli(ssrc_receiver, ssrc_sender);
//     rtcp_socket
//         .send_to(&pli_packet.a_bytes(), sender_rtcp_addr)
//         .map_err(|_| MediaError::SocketError("Failed to send initial PLI request".to_string()))?;

//     let rtcp_socket_clone = rtcp_socket
//         .try_clone()
//         .map_err(|_| MediaError::SocketError("Failed to clone RTCP socket".to_string()))?;

// //     let (tx, rx) = mpsc::sync_channel(0);
// //     let (tx1, rx1) = mpsc::sync_channel(0);
// //     let (pli_request_tx, pli_request_rx) = mpsc::channel::<()>();

//     let rtcp_sender_handle = thread::spawn(move || {
//         let _ = rtcp_sender_loop(
//             rtcp_socket_clone,
//             pli_request_rx,
//             sender_rtcp_addr,
//             ssrc_receiver,
//             ssrc_sender,
//         );
//     });

// //     let receiving_handle = thread::spawn(move || {
// //         let _ = receiving_loop(rtp_socket, tx);
// //     });

// //     let decoding_handle = thread::spawn(move || {
// //         let _ = decoding_loop(rx, tx1, pli_request_tx);
// //     });

//     displaying_loop_ui(rx1, ui_sender);

//     rtcp_sender_handle.join().ok();
//     receiving_handle.join().ok();
//     decoding_handle.join().ok();

//     Ok(())
// }

// pub fn displaying_loop_ui(receiver: Receiver<FrameRgb8>, ui_sender: Sender<FrameRgb8>) {
//     loop {
//         match receiver.recv() {
//             Ok(frame) => {
//                 // Enviar frame a la interfaz
//                 if ui_sender.send(frame).is_err() {
//                     println!("[DISPLAY-UI] UI closed, stopping display loop");
//                     break;
//                 }
//             }
//             Err(e) => {
//                 eprintln!("[DISPLAY-UI] Error receiving frame: {:?}", e);
//                 break;
//             }
//         }
//     }
// }
