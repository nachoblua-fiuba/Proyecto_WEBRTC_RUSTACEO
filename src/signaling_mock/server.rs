use crate::protocol::peer_server::{Message, encode_message, make_list_calls_reply_message};
use std::collections::HashMap;
use std::io::Write;
use std::net::TcpStream;

pub struct CallInfo {
    pub call_id: String,
    pub offer: Message,
    pub host_addr: String,
    pub guest_addr: Option<String>,
}

pub struct SignalingServer {
    pub calls: HashMap<String, CallInfo>, // call_id -> CallInfo
    pub connections: HashMap<String, TcpStream>, // addr -> TcpStream
}

impl SignalingServer {
    pub fn new() -> Self {
        Self {
            calls: HashMap::new(),
            connections: HashMap::new(),
        }
    }

    /// Procesa un mensaje recibido desde un peer
    pub fn handle_message(
        &mut self,
        msg: Message,
        sender_addr: &str,
    ) -> Result<(), std::io::Error> {
        match msg.action {
            3 => self.create_call(msg, sender_addr),
            2 => self.list_calls(sender_addr),
            0 => self.send_offer(msg, sender_addr),
            1 => self.send_answer(msg, sender_addr),
            _ => Ok(()),
        }
    }

    /// Crear llamada: guarda el offer y el host
    fn create_call(&mut self, msg: Message, sender_addr: &str) -> Result<(), std::io::Error> {
        let call_id = self.generate_new_call_id();
        let call_info = CallInfo {
            call_id: call_id.clone(),
            offer: msg,
            host_addr: sender_addr.to_string(),
            guest_addr: None,
        };
        self.calls.insert(call_id.clone(), call_info);

        // Comentamos la parte que enviaba el mensaje al host
        // if let Some(stream) = self.connections.get_mut(sender_addr) {
        //     let reply_msg = make_call_created_reply_message(&call_id, sender_addr);
        //     if let Ok(reply) = encode_message(&reply_msg) {
        //         stream.write_all(reply.as_bytes())?;
        //     } else {
        //         eprintln!("Error codificando reply create_call");
        //     }
        // }
        Ok(())
    }

    /// Listar llamadas disponibles
    fn list_calls(&mut self, sender_addr: &str) -> Result<(), std::io::Error> {
        let lista = self
            .calls
            .values()
            .map(|c| c.call_id.as_str())
            .collect::<Vec<_>>()
            .join(",");

        if let Some(stream) = self.connections.get_mut(sender_addr) {
            let reply_msg = make_list_calls_reply_message(sender_addr, &lista);
            if let Ok(reply) = encode_message(&reply_msg) {
                stream.write_all(reply.as_bytes())?;
            } else {
                eprintln!("Error codificando reply list_calls");
            }
        }
        Ok(())
    }

    /// Enviar offer al guest
    fn send_offer(&mut self, msg: Message, sender_addr: &str) -> Result<(), std::io::Error> {
        if let Some(call_info) = self.calls.get(&msg.call_id) {
            if let Some(stream) = self.connections.get_mut(sender_addr) {
                if let Ok(reply) = encode_message(&call_info.offer) {
                    stream.write_all(reply.as_bytes())?;
                } else {
                    eprintln!("Error codificando offer");
                }
            }
        }
        Ok(())
    }

    /// Enviar answer al host
    fn send_answer(&mut self, msg: Message, sender_addr: &str) -> Result<(), std::io::Error> {
        if let Some(call_info) = self.calls.get_mut(&msg.call_id) {
            call_info.guest_addr = Some(sender_addr.to_string());
            if let Some(stream) = self.connections.get_mut(&call_info.host_addr) {
                if let Ok(reply) = encode_message(&msg) {
                    stream.write_all(reply.as_bytes())?;
                } else {
                    eprintln!("Error codificando answer");
                }
            }
        }
        Ok(())
    }

    /// Genera un nuevo call_id
    fn generate_new_call_id(&self) -> String {
        let mut id = 1;
        while self.calls.contains_key(&id.to_string()) {
            id += 1;
        }
        id.to_string()
    }

    /// Agrega una nueva conexión
    pub fn add_connection(&mut self, addr: &str, stream: TcpStream) {
        self.connections.insert(addr.to_string(), stream);
    }
}
