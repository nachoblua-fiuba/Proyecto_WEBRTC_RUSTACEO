use crate::config::utils::{load_bool_or_default, load_u16_or_default, load_u32_or_default};

pub enum DcepDecision {
    Accept(Vec<u8>),
    Reject,
}
pub struct DcepConfig {
    pub message_type_open: u8,

    pub data_channel_reliable: u8,
    pub data_channel_reliable_unordered: u8,
    pub data_channel_pr_rexmit: u8,
    pub data_channel_pr_rexmit_unordered: u8,

    pub priority: u16,
    pub reliability_param: u32,
}

pub struct DcepOpen {
    pub channel_type: u8,
    pub priority: u16,
    pub reliability_param: u32,
    pub label: Vec<u8>,
    pub protocol: Vec<u8>,
}

pub struct DcepPolicy {
    pub allow_reliable_ordered: bool,
    pub allow_reliable_unordered: bool,
    pub allow_unreliable_ordered: bool,
    pub allow_unreliable_unordered: bool,
    pub max_priority: u16,
    pub max_reliability_param: u32,
}

impl DcepPolicy {
    pub fn load() -> Self {
        Self {
            allow_reliable_ordered: load_bool_or_default("sctp", "allow_reliable_ordered", true),
            allow_reliable_unordered: load_bool_or_default(
                "sctp",
                "allow_reliable_unordered",
                true,
            ),
            allow_unreliable_ordered: load_bool_or_default(
                "sctp",
                "allow_unreliable_ordered",
                false,
            ),
            allow_unreliable_unordered: load_bool_or_default(
                "sctp",
                "allow_unreliable_unordered",
                false,
            ),
            max_priority: load_u16_or_default("sctp", "max_priority", 1024),
            max_reliability_param: load_u32_or_default("sctp", "max_reliability_param", 0),
        }
    }
}
