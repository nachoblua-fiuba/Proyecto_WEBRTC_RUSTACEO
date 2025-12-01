use crate::ice_stun::candidate_type::CandidateType;
use crate::ice_stun::component::Component;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::utils::{
    build_candidate_from_parts, parse_candidate_line, parse_optional_fields,
};

use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::Arc;

pub struct Candidate {
    foundation: String,
    component: Component,
    candidate_type: CandidateType,
    addr: SocketAddr,
    priority: u32,
    socket: Option<Arc<UdpSocket>>,
    id: u64,
    base_id: Option<u64>,
    related_addr: Option<IpAddr>,
    related_port: Option<u16>,
}

impl Candidate {
    pub fn new_local(
        foundation: String,
        component: Component,
        candidate_type: CandidateType,
        addr: SocketAddr,
        socket: Option<Arc<UdpSocket>>,
        id: u64,
        base_id: Option<u64>,
        related_addr: Option<IpAddr>,
        related_port: Option<u16>,
    ) -> Self {
        let priority = Self::calc_priority_static(&component, &candidate_type);

        Candidate {
            foundation,
            component,
            candidate_type,
            addr,
            priority,
            socket,
            id,
            base_id,
            related_addr,
            related_port,
        }
    }

    pub fn new_remote(
        foundation: String,
        component: Component,
        candidate_type: CandidateType,
        addr: SocketAddr,
        remote_priority: u32,
        id: u64,
        related_addr: Option<IpAddr>,
        related_port: Option<u16>,
    ) -> Self {
        Candidate {
            foundation,
            component,
            candidate_type,
            addr,
            priority: remote_priority,
            socket: None,
            id,
            base_id: None,
            related_addr,
            related_port,
        }
    }

    pub fn foundation(&self) -> &str {
        &self.foundation
    }

    pub fn component(&self) -> Component {
        self.component
    }

    pub fn candidate_type(&self) -> &CandidateType {
        &self.candidate_type
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn priority(&self) -> u32 {
        self.priority
    }

    pub fn socket(&self) -> Option<&Arc<UdpSocket>> {
        self.socket.as_ref()
    }

    pub fn socket_mut(&mut self) -> Option<&mut Arc<UdpSocket>> {
        self.socket.as_mut()
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn base_id(&self) -> Option<u64> {
        self.base_id
    }

    pub fn take_socket(&mut self) -> Option<Arc<UdpSocket>> {
        self.socket.take()
    }

    pub fn related_addr(&self) -> Option<IpAddr> {
        self.related_addr
    }

    pub fn related_port(&self) -> Option<u16> {
        self.related_port
    }

    pub fn is_host(&self) -> bool {
        self.candidate_type.is_host()
    }

    pub fn is_server_reflexive(&self) -> bool {
        self.candidate_type.is_reflexive()
    }

    pub fn to_sdp(&self) -> String {
        let component_id = match self.component {
            Component::RTP => 1,
            Component::RTCP => 2,
        };
        let candidate_type = match self.candidate_type {
            CandidateType::Host => "host",
            CandidateType::Reflexive => "srflx",
        };
        let ip = self.addr.ip();
        let port = self.addr.port();
        let mut line = format!(
            "candidate:{} {} udp {} {} {} typ {}",
            self.foundation, component_id, self.priority, ip, port, candidate_type,
        );
        if let (Some(raddr), Some(rport)) = (&self.related_addr, self.related_port) {
            line.push_str(&format!(" raddr {} rport {}", raddr, rport));
        }
        line.push_str(" generation 0");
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
            self.addr.ip(),
            self.addr.port(),
            match self.candidate_type {
                CandidateType::Host => "HOST",
                CandidateType::Reflexive => "SRFLX",
            }
        )
    }

    pub fn calc_priority_static(component: &Component, candidate_type: &CandidateType) -> u32 {
        let type_pref = match candidate_type {
            CandidateType::Host => 126,
            CandidateType::Reflexive => 100,
        };

        let local_pref: u32 = 65535;

        let component_id: u32 = match component {
            Component::RTP => 1,
            Component::RTCP => 2,
        };

        (1 << 24) * type_pref + (1 << 8) * local_pref + (256 - component_id)
    }

    pub fn calc_priority(&self) -> u32 {
        Self::calc_priority_static(&self.component, &self.candidate_type)
    }
}
