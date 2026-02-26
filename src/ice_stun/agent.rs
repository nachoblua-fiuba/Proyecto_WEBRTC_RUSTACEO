use std::collections::HashMap;
use std::net::ToSocketAddrs;

use crate::config::utils::{load_int, load_string};
use crate::ice_stun::candidate::Candidate;
use crate::ice_stun::checklist::CheckList;
use crate::ice_stun::checks::run_all_connectivity_checks;
use crate::ice_stun::component::Component;
use crate::ice_stun::credentials::IceCredentials;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::gatherer::{
    gather_host_candidates_from_interfaces, gather_reflexive_candidates,
};
use crate::ice_stun::ice_transport::IceTransport;
use crate::ice_stun::pair::CandidatePair;
use crate::ice_stun::utils::{generate_pwd, generate_ufrag};
use crate::ice_stun::utils_gatherer::create_host_candidates_from_raw;
use crate::logging::logger::SimpleLogger;
use std::sync::Arc;

pub struct IceAgent {
    controlling: bool,
    components_count: u8,

    local_candidates: Vec<Arc<Candidate>>,
    remote_candidates: Vec<Arc<Candidate>>,

    checklists: HashMap<u8, CheckList>,

    local_credentials: IceCredentials,
    remote_credentials: Option<IceCredentials>,
}

impl IceAgent {
    /// Crea un nuevo agente ICE vacío (candidatos se agregan luego).
    pub fn new(controlling: bool, components_count: u8) -> Self {
        let logger = SimpleLogger::new(
            &format!(
                "ICE_AGENT_{}",
                if controlling {
                    "CONTROLLING"
                } else {
                    "CONTROLLED"
                }
            ),
            "ice.log",
        );
        logger.info(&format!(
            "Creando agente ICE (controlling: {}, componentes: {})",
            controlling, components_count
        ));
        IceAgent {
            controlling,
            components_count,
            local_candidates: Vec::new(),
            remote_candidates: Vec::new(),
            checklists: HashMap::new(),
            local_credentials: IceCredentials::new(generate_ufrag(), generate_pwd()),
            remote_credentials: None,
        }
    }

    pub fn is_controlling(&self) -> bool {
        self.controlling
    }

    pub fn components_count(&self) -> u8 {
        self.components_count
    }

    pub fn local_candidates(&self) -> &Vec<Arc<Candidate>> {
        &self.local_candidates
    }

    pub fn remote_candidates(&self) -> &Vec<Arc<Candidate>> {
        &self.remote_candidates
    }

    pub fn checklists(&self) -> &HashMap<u8, CheckList> {
        &self.checklists
    }

    pub fn get_local_credential(&self) -> (&String, &String) {
        (
            self.local_credentials.get_ufrag(),
            self.local_credentials.get_pwd(),
        )
    }

    pub fn remote_credentials(&self) -> &Option<IceCredentials> {
        &self.remote_credentials
    }

    pub fn local_candidates_iter(&self) -> impl Iterator<Item = &Arc<Candidate>> {
        self.local_candidates.iter()
    }

    pub fn remote_candidates_iter(&self) -> impl Iterator<Item = &Arc<Candidate>> {
        self.remote_candidates.iter()
    }

    pub fn add_local_candidate(&mut self, cand: Arc<Candidate>) {
        self.local_candidates.push(cand);
    }

    pub fn add_remote_candidate(&mut self, candidate: Candidate) {
        self.remote_candidates.push(Arc::new(candidate));
    }

    pub fn set_remote_credentials(&mut self, cred: IceCredentials) {
        self.remote_credentials = Some(cred);
    }

    pub fn gather_candidates(&mut self) -> Result<(), IceError> {
        let logger = SimpleLogger::new("ICE_GATHER", "ice.log");
        logger.info("Recolectando candidatos ICE");
        let host_raw = gather_host_candidates_from_interfaces()?;
        create_host_candidates_from_raw(host_raw, &mut self.local_candidates)?;
        let stun_name = load_string("ice", "stun_server")?;
        let stun_port = load_int("ice", "stun_port")? as u16;
        let stun_server = (stun_name.as_str(), stun_port)
            .to_socket_addrs()?
            .next()
            .ok_or(IceError::ParseError("No STUN address resolved".into()))?;
        gather_reflexive_candidates(&mut self.local_candidates, stun_server);
        logger.info("Candidatos recolectados exitosamente");
        Ok(())
    }

    pub fn create_pairs(&mut self) -> Result<(), IceError> {
        let mut by_component: HashMap<Component, Vec<CandidatePair>> = HashMap::new();
        for local in &self.local_candidates {
            let local_comp = local.component();
            for remote in &self.remote_candidates {
                if remote.component() != local_comp {
                    continue;
                }
                let pair = CandidatePair::new(
                    rand::random::<u64>(),
                    Arc::clone(local),
                    Arc::clone(remote),
                    self.controlling,
                );
                by_component.entry(local_comp).or_default().push(pair);
            }
        }
        for (component, pairs) in by_component.into_iter() {
            let checklist = CheckList::new(component, pairs, true);
            let index = component.index();
            self.checklists.insert(index, checklist);
        }
        Ok(())
    }

    pub fn start_connectivity_checks(&mut self) -> Result<Vec<IceTransport>, IceError> {
        let logger = SimpleLogger::new("ICE_CHECKS", "ice.log");
        logger.info("Iniciando verificaciones de conectividad");
        let local_ufrag = self.local_credentials.get_ufrag();
        let local_pwd = self.local_credentials.get_pwd();
        let remote_creds = match &self.remote_credentials {
            Some(c) => c,
            None => {
                return Err(IceError::SignalingFailed {
                    reason: ("No credential from sdp".to_string()),
                });
            }
        };
        let remote_ufrag = remote_creds.get_ufrag();
        let transport = run_all_connectivity_checks(
            &mut self.checklists,
            self.controlling,
            local_ufrag,
            remote_ufrag,
            local_pwd,
        )?;
        logger.info("Verificaciones de conectividad completadas");
        Ok(transport)
    }
}
