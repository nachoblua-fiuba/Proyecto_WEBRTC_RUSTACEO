use crate::config::utils::{load_u8_or_default, load_u16_or_default, load_u32_or_default};
use crate::sctp::dcep::{DcepConfig, DcepDecision, DcepOpen, DcepPolicy};
use crate::sctp::errors::DcepError;

/// Parsea y valida un mensaje DCEP OPEN desde un slice de bytes.
pub fn parse_and_validate_dcep_open(data: &[u8]) -> Result<DcepOpen, DcepError> {
    if data.len() < 12 {
        return Err(DcepError::TooShort);
    }
    let msg_type = data[0];
    let dcep_open_type = load_u8_or_default("sctp", "dcep_message_type_open", 0x03);
    if msg_type != dcep_open_type {
        return Err(DcepError::InvalidMessageType {
            found: msg_type,
            expected: dcep_open_type,
        });
    }
    let channel_type = data[1];
    let priority = u16::from_be_bytes([data[2], data[3]]);
    let reliability_param = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    let label_len = u16::from_be_bytes([data[8], data[9]]) as usize;
    let protocol_len = u16::from_be_bytes([data[10], data[11]]) as usize;
    let expected_len = 12 + label_len + protocol_len;
    if data.len() < expected_len {
        return Err(DcepError::InvalidLengths);
    }
    let label_start = 12;
    let label_end = label_start + label_len;
    let protocol_end = label_end + protocol_len;
    Ok(DcepOpen {
        channel_type,
        priority,
        reliability_param,
        label: data[label_start..label_end].to_vec(),
        protocol: data[label_end..protocol_end].to_vec(),
    })
}

/// Valida un mensaje DCEP OPEN contra la política configurada.
pub fn validate_dcep_open_policy(open: &DcepOpen, policy: &DcepPolicy) -> bool {
    let channel_reliable_ordered = load_u8_or_default("sctp", "channel_reliable_ordered", 0x00);
    let channel_reliable_unordered = load_u8_or_default("sctp", "channel_reliable_unordered", 0x80);
    let channel_unreliable_ordered = load_u8_or_default("sctp", "channel_unreliable_ordered", 0x01);
    let channel_unreliable_unordered =
        load_u8_or_default("sctp", "channel_unreliable_unordered", 0x81);
    let channel_allowed = match open.channel_type {
        v if v == channel_reliable_ordered => policy.allow_reliable_ordered,
        v if v == channel_reliable_unordered => policy.allow_reliable_unordered,
        v if v == channel_unreliable_ordered => policy.allow_unreliable_ordered,
        v if v == channel_unreliable_unordered => policy.allow_unreliable_unordered,
        _ => false,
    };
    channel_allowed
        && open.priority <= policy.max_priority
        && open.reliability_param <= policy.max_reliability_param
}

/// Parsea, valida y evalúa un mensaje DCEP OPEN aplicando la política configurada.
pub fn analyze_dcep_open(data: &[u8], policy: &DcepPolicy) -> DcepDecision {
    let open = match parse_and_validate_dcep_open(data) {
        Ok(v) => v,
        Err(_) => return DcepDecision::Reject,
    };

    if !validate_dcep_open_policy(&open, policy) {
        return DcepDecision::Reject;
    }

    DcepDecision::Accept(dcep_ack())
}

/// Carga la configuración DCEP desde la sección `[sctp]` del archivo de configuración.
///
/// Usa valores por defecto del protocolo si alguna clave no está presente.
pub fn load_dcep_config() -> DcepConfig {
    DcepConfig {
        message_type_open: load_u8_or_default("sctp", "dcep_message_type_open", 0x03),
        data_channel_reliable: load_u8_or_default("sctp", "data_channel_reliable", 0x00),
        data_channel_reliable_unordered: load_u8_or_default(
            "sctp",
            "data_channel_reliable_unordered",
            0x80,
        ),
        data_channel_pr_rexmit: load_u8_or_default(
            "sctp",
            "data_channel_partial_reliable_rexmit",
            0x01,
        ),
        data_channel_pr_rexmit_unordered: load_u8_or_default(
            "sctp",
            "data_channel_partial_reliable_rexmit_unordered",
            0x81,
        ),
        priority: load_u16_or_default("sctp", "dcep_priority", 0),
        reliability_param: load_u32_or_default("sctp", "dcep_reliability_param", 0),
    }
}

/// Construye los bytes de un mensaje DCEP OPEN a partir de una configuración y parámetros del canal.
pub fn build_dcep_channel_open_bytes(
    cfg: &DcepConfig,
    label: &str,
    reliable: bool,
    ordered: bool,
) -> Vec<u8> {
    let channel_type = match (reliable, ordered) {
        (true, true) => cfg.data_channel_reliable,
        (true, false) => cfg.data_channel_reliable_unordered,
        (false, true) => cfg.data_channel_pr_rexmit,
        (false, false) => cfg.data_channel_pr_rexmit_unordered,
    };
    let label_bytes = label.as_bytes();
    let protocol_bytes: &[u8] = &[];
    let label_len = label_bytes.len() as u16;
    let protocol_len = protocol_bytes.len() as u16;
    let mut buf = Vec::with_capacity(12 + label_bytes.len() + protocol_bytes.len());
    buf.push(cfg.message_type_open);
    buf.push(channel_type);
    buf.extend_from_slice(&cfg.priority.to_be_bytes());
    buf.extend_from_slice(&cfg.reliability_param.to_be_bytes());
    buf.extend_from_slice(&label_len.to_be_bytes());
    buf.extend_from_slice(&protocol_len.to_be_bytes());
    buf.extend_from_slice(label_bytes);
    buf.extend_from_slice(protocol_bytes);
    buf
}

/// Construye los bytes de un mensaje DCEP OPEN cargando la configuración desde `[sctp]`.
pub fn dcep_channel_open(label: &str, reliable: bool, ordered: bool) -> Vec<u8> {
    let cfg = load_dcep_config();
    build_dcep_channel_open_bytes(&cfg, label, reliable, ordered)
}

/// Construye los bytes de un mensaje DCEP ACK.
pub fn dcep_ack() -> Vec<u8> {
    let dcep_ack_type = load_u8_or_default("sctp", "dcep_message_type_ack", 0x02);

    vec![dcep_ack_type]
}

/// Devuelve `true` si `data` corresponde a un mensaje DCEP OPEN.
pub fn is_dcep_open_packet(data: &[u8]) -> bool {
    if data.is_empty() {
        return false;
    }

    let dcep_open_type = load_u8_or_default("sctp", "dcep_message_type_open", 0x03);

    data[0] == dcep_open_type
}

/// Devuelve `true` si `data` corresponde a un mensaje DCEP ACK.
pub fn is_dcep_ack_packet(data: &[u8]) -> bool {
    if data.is_empty() {
        return false;
    }

    let dcep_ack_type = load_u8_or_default("sctp", "dcep_message_type_ack", 0x02);

    data[0] == dcep_ack_type
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn make_dcep_open(channel_type: u8, priority: u16, reliability: u32, label: &str) -> Vec<u8> {
        let msg_type = load_u8_or_default("sctp", "dcep_message_type_open", 0x03);
        let label_bytes = label.as_bytes();
        let label_len = label_bytes.len() as u16;
        let protocol_len: u16 = 0;
        let mut buf = vec![msg_type, channel_type];
        buf.extend_from_slice(&priority.to_be_bytes());
        buf.extend_from_slice(&reliability.to_be_bytes());
        buf.extend_from_slice(&label_len.to_be_bytes());
        buf.extend_from_slice(&protocol_len.to_be_bytes());
        buf.extend_from_slice(label_bytes);
        buf
    }

    #[test]
    fn test_parse_dcep_open_valid() {
        let data = make_dcep_open(0x00, 0, 0, "my-channel");
        let open = parse_and_validate_dcep_open(&data).unwrap();
        assert_eq!(open.channel_type, 0x00);
        assert_eq!(open.priority, 0);
        assert_eq!(open.reliability_param, 0);
        assert_eq!(open.label, b"my-channel");
    }

    #[test]
    fn test_parse_dcep_open_too_short() {
        let data = vec![0x03, 0x00, 0x00]; // menos de 12 bytes
        assert!(parse_and_validate_dcep_open(&data).is_err());
    }

    #[test]
    fn test_parse_dcep_open_wrong_type() {
        let mut data = make_dcep_open(0x00, 0, 0, "label");
        data[0] = 0xFF; // type byte incorrecto
        assert!(parse_and_validate_dcep_open(&data).is_err());
    }

    #[test]
    fn test_parse_dcep_open_label_len_exceeds_buffer() {
        let msg_type = load_u8_or_default("sctp", "dcep_message_type_open", 0x03);
        let mut buf = vec![msg_type, 0x00];
        buf.extend_from_slice(&0u16.to_be_bytes()); // priority
        buf.extend_from_slice(&0u32.to_be_bytes()); // reliability
        buf.extend_from_slice(&100u16.to_be_bytes()); // label_len=100
        buf.extend_from_slice(&0u16.to_be_bytes()); // protocol_len=0
        // no agregamos los 100 bytes del label
        assert!(parse_and_validate_dcep_open(&buf).is_err());
    }

    #[test]
    fn test_parse_dcep_open_empty_label() {
        let data = make_dcep_open(0x00, 0, 0, "");
        let open = parse_and_validate_dcep_open(&data).unwrap();
        assert!(open.label.is_empty());
    }
}
