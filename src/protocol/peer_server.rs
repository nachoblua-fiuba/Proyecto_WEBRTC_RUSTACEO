/// Constantes para roles
pub const ROLE_HOST: u8 = 0;
pub const ROLE_GUEST: u8 = 1;

/// Constantes para acciones
pub const ACTION_OFFER: u8 = 0;
pub const ACTION_ANSWER: u8 = 1;
pub const ACTION_LIST_CALLS: u8 = 2;
pub const ACTION_CREATE_CALL: u8 = 3;

/// Estructura de mensaje del protocolo peer-server
pub struct Message {
    pub role: u8,
    pub action: u8,
    pub call_id: String,
    pub addr: String,
    pub payload: String,
}

#[derive(Debug)]
pub enum ProtocolError {
    MissingField(&'static str),
    ParseError(String),
    InvalidFormat(String),
}

/// Codifica el mensaje en formato pipe (|)
pub fn encode_message(msg: &Message) -> Result<String, ProtocolError> {
    if msg.call_id.trim().is_empty() {
        return Err(ProtocolError::MissingField("call_id"));
    }
    if msg.addr.trim().is_empty() {
        return Err(ProtocolError::MissingField("addr"));
    }
    if msg.call_id.contains('|') || msg.addr.contains('|') {
        return Err(ProtocolError::InvalidFormat(
            "Campos no deben contener '|'".into(),
        ));
    }
    Ok(format!(
        "{}|{}|{}|{}|{}|\n",
        msg.role, msg.action, msg.call_id, msg.addr, msg.payload
    ))
}

/// Decodifica el mensaje en formato pipe (|)
pub fn decode_message(input: &str) -> Result<Message, ProtocolError> {
    let line = input.trim_end_matches('\n');
    let mut parts = line.splitn(5, '|');
    let role = parts
        .next()
        .ok_or(ProtocolError::MissingField("role"))?
        .parse::<u8>()
        .map_err(|_| ProtocolError::ParseError("Role inválido".into()))?;
    let action = parts
        .next()
        .ok_or(ProtocolError::MissingField("action"))?
        .parse::<u8>()
        .map_err(|_| ProtocolError::ParseError("Action inválido".into()))?;
    let call_id = parts
        .next()
        .ok_or(ProtocolError::MissingField("call_id"))?
        .to_string();
    let addr = parts
        .next()
        .ok_or(ProtocolError::MissingField("addr"))?
        .to_string();
    let payload = parts.next().unwrap_or("").to_string();
    Ok(Message {
        role,
        action,
        call_id,
        addr,
        payload,
    })
}

/// Crea el mensaje para que el host cree una videollamada
pub fn make_host_create_call_message(addr: &str, sdp_offer: &str) -> Message {
    Message {
        role: ROLE_HOST,
        action: ACTION_CREATE_CALL,
        call_id: "0".to_string(), // 0 al crear videollamada
        addr: addr.to_string(),
        payload: sdp_offer.to_string(),
    }
}

pub fn make_guest_join_call_message(call_id: &str, addr: &str, sdp_answer: &str) -> Message {
    Message {
        role: ROLE_GUEST,
        action: ACTION_ANSWER,
        call_id: call_id.to_string(),
        addr: addr.to_string(),
        payload: sdp_answer.to_string(),
    }
}

/// Guest pide la lista de videollamadas disponibles
pub fn make_guest_view_calls_message(addr: &str) -> Message {
    Message {
        role: ROLE_GUEST,
        action: ACTION_LIST_CALLS,
        call_id: "0".to_string(), // 0 cuando no aplica
        addr: addr.to_string(),
        payload: String::new(), // vacío
    }
}

/// Guest elige una videollamada y pide el offer
pub fn make_guest_choice_call_message(call_id: &str, addr: &str) -> Message {
    Message {
        role: ROLE_GUEST,
        action: ACTION_OFFER,
        call_id: call_id.to_string(),
        addr: addr.to_string(),
        payload: String::new(),
    }
}

pub fn make_list_calls_reply_message(sender_addr: &str, lista: &str) -> Message {
    Message {
        role: ROLE_GUEST,
        action: ACTION_LIST_CALLS,
        call_id: "0".to_string(),
        addr: sender_addr.to_string(),
        payload: lista.to_string(),
    }
}

pub fn make_call_created_reply_message(call_id: &str, sender_addr: &str) -> Message {
    Message {
        role: ROLE_HOST,
        action: ACTION_CREATE_CALL,
        call_id: call_id.to_string(),
        addr: sender_addr.to_string(),
        payload: "CALL_CREATED".to_string(),
    }
}
