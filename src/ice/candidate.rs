use crate::ice::candidate_type::CandidateType;
use crate::ice::component::Component;
use crate::ice::errors::IceError;
use crate::ice::utils::{build_candidate_from_parts, parse_candidate_line, parse_optional_fields};
use std::hash::{Hash, Hasher};
use std::net::UdpSocket;

pub const HOST_ONLY: bool = true;

/// Representa un candidato de ICE (host, reflexive, relayed)
#[derive(Debug)]
pub struct Candidate {
    foundation: String,
    component: Component,
    candidate_type: CandidateType,
    address: String,
    port: u16,
    transport: String,
    related_address: Option<String>,
    related_port: Option<u16>,
    generation: u32,
    priority: u32,
    socket: Option<UdpSocket>,
}

impl Candidate {
    pub fn new(
        foundation: String,
        component: Component,
        candidate_type: CandidateType,
        address: String,
        port: u16,
        transport: String,
        related_address: Option<String>,
        related_port: Option<u16>,
        generation: u32,
        priority: u32,
        socket: Option<UdpSocket>,
    ) -> Self {
        Candidate {
            foundation,
            component,
            candidate_type,
            address,
            port,
            transport,
            related_address,
            related_port,
            generation,
            priority,
            socket,
        }
    }

    pub fn foundation(&self) -> &str {
        &self.foundation
    }
    pub fn component(&self) -> &Component {
        &self.component
    }
    pub fn candidate_type(&self) -> &CandidateType {
        &self.candidate_type
    }
    pub fn address(&self) -> &str {
        &self.address
    }
    pub fn port(&self) -> u16 {
        self.port
    }
    pub fn ip(&self) -> &String {
        &self.address
    }

    pub fn transport(&self) -> &str {
        &self.transport
    }
    pub fn related_address(&self) -> Option<&str> {
        self.related_address.as_deref()
    }
    pub fn related_port(&self) -> Option<u16> {
        self.related_port
    }
    pub fn generation(&self) -> u32 {
        self.generation
    }
    pub fn is_host(&self) -> bool {
        matches!(self.candidate_type, CandidateType::Host)
    }
    pub fn is_relayed(&self) -> bool {
        matches!(self.candidate_type, CandidateType::Relayed)
    }
    pub fn is_server_reflexive(&self) -> bool {
        matches!(self.candidate_type, CandidateType::Reflexive)
    }

    fn calc_priority(&self) -> u32 {
        let type_pref = match self.candidate_type {
            CandidateType::Host => 126,
            CandidateType::Reflexive => 100,
            CandidateType::Relayed => 0,
        };
        let local_pref: u32 = 65535;
        let component_id: u32 = match self.component {
            Component::RTP => 1,
            Component::RTCP => 2,
        };
        (1 << 24) * type_pref + (1 << 8) * local_pref + (256 - component_id)
    }

    pub fn to_sdp(&self) -> String {
        let mut line = format!(
            "candidate:{} {} {} {} {} {} typ {}",
            self.foundation,
            match self.component {
                Component::RTP => 1,
                Component::RTCP => 2,
            },
            self.transport,
            self.calc_priority(),
            self.address,
            self.port,
            match self.candidate_type {
                CandidateType::Host => "host",
                CandidateType::Reflexive => "srflx",
                CandidateType::Relayed => "relay",
            }
        );
        if let (Some(rel_addr), Some(rel_port)) = (&self.related_address, self.related_port) {
            line.push_str(&format!(" raddr {} rport {}", rel_addr, rel_port));
        }
        line.push_str(&format!(" generation {}", self.generation));
        line
    }

    pub fn from_sdp(line: &str) -> Result<Self, IceError> {
        let parts = parse_candidate_line(line)?;
        let (related_address, related_port, generation) = parse_optional_fields(&parts[8..])?;
        build_candidate_from_parts(&parts, related_address, related_port, generation)
    }

    pub fn unique_id(&self) -> String {
        format!(
            "{}-{}-{}-{}-{}",
            self.foundation,
            match self.component {
                Component::RTP => "RTP",
                Component::RTCP => "RTCP",
            },
            self.address,
            self.port,
            match self.candidate_type {
                CandidateType::Host => "HOST",
                CandidateType::Reflexive => "SRFLX",
                CandidateType::Relayed => "RELAY",
            }
        )
    }

    pub fn priority(&self) -> u32 {
        let type_pref = self.candidate_type.priority();
        type_pref
    }

    pub fn set_port(&mut self, new_port: u16) {
        self.port = new_port;
    }

    pub fn equals_default(&self, other: &Candidate) -> bool {
        self.equals(other, HOST_ONLY)
    }

    pub fn get_socket(&self) -> &Option<UdpSocket> {
        &self.socket
    }

    pub fn take_socket(&mut self) -> Option<UdpSocket> {
        self.socket.take()
    }

    pub fn get_priority(&self) -> u32 {
        self.priority
    }

    pub fn socket_ref(&self) -> Option<&UdpSocket> {
        self.socket.as_ref()
    }


    pub fn equals(&self, other: &Candidate, host_only: bool) -> bool {
        if self.foundation != other.foundation
            || self.component != other.component
            || self.candidate_type != other.candidate_type
            || self.address != other.address
            || self.port != other.port
        {
            return false;
        }

        if !host_only {
            if self.related_address != other.related_address
                || self.related_port != other.related_port
            {
                return false;
            }
        }
        true
    }

    pub fn hash_with_host_only<H: Hasher>(&self, state: &mut H, host_only: bool) {
        self.foundation.hash(state);
        self.component.hash(state);
        self.candidate_type.hash(state);
        self.address.hash(state);
        self.port.hash(state);
        if !host_only {
            self.related_address.hash(state);
            self.related_port.hash(state);
        }
    }
}

impl Hash for Candidate {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash_with_host_only(state, HOST_ONLY)
    }
}
