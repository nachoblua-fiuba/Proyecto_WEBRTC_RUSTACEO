#[derive(Debug, PartialEq)]
pub enum MediaAttribute {
    RtpMap {
        payload: u8,
        codec: String,
    },
    Fmtp {
        payload: u8,
        params: String,
    },
    Candidate(String),
    Direction(String),
    Ssrc {
        id: u32,
        attribute: String,
        value: String,
    },
    Generic {
        key: String,
        value: String,
    },
}

impl MediaAttribute {
    pub fn payload(&self) -> Option<u8> {
        match self {
            MediaAttribute::RtpMap { payload, .. } => Some(*payload),
            MediaAttribute::Fmtp { payload, .. } => Some(*payload),
            _ => None,
        }
    }

    pub fn key_value(&self) -> Option<(&str, &str)> {
        match self {
            MediaAttribute::Generic { key, value } => Some((key.as_str(), value.as_str())),
            _ => None,
        }
    }

    pub fn codec(&self) -> Option<&str> {
        match self {
            MediaAttribute::RtpMap { codec, .. } => Some(codec.as_str()),
            _ => None,
        }
    }

    pub fn params(&self) -> Option<&str> {
        match self {
            MediaAttribute::Fmtp { params, .. } => Some(params.as_str()),
            _ => None,
        }
    }

    pub fn direction(&self) -> Option<&str> {
        match self {
            MediaAttribute::Direction(d) => Some(d.as_str()),
            _ => None,
        }
    }

    pub fn candidate(&self) -> Option<&str> {
        match self {
            MediaAttribute::Candidate(c) => Some(c.as_str()),
            _ => None,
        }
    }

    pub fn ssrc(&self) -> Option<(u32, String, String)> {
        if let MediaAttribute::Ssrc {
            id,
            attribute,
            value,
        } = self
        {
            Some((*id, attribute.clone(), value.clone()))
        } else {
            None
        }
    }
}
