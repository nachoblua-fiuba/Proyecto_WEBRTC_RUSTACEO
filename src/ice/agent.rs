use std::collections::HashMap;
use std::net::UdpSocket;

use crate::ice::candidate::Candidate;
use crate::ice::candidate_type::CandidateType;
use crate::ice::channel::{IceChannel, IceMessage};
use crate::ice::check_list::CheckList;
use crate::ice::checks::run_all_connectivity_checks;
use crate::ice::component::Component;
use crate::ice::credentials::IceCredentials;
use crate::ice::errors::IceError;
use crate::ice::gatherer::gather_host_candidates_from_interfaces;
use crate::ice::ice_transport::IceTransport;
use crate::ice::pair::CandidatePair;
use crate::ice::state::IceAgentState;
use crate::ice::utils::{generate_pwd, generate_ufrag, make_candidate_pair_id};

/// Representa un agente ICE que mantiene el estado de candidatos y pares,
/// pero no ejecuta concurrencia ni signaling. Permite trickle o bloqueante.
pub struct IceAgent {
    /// Estado global del agente
    state: IceAgentState,

    /// Determina si este agente es controlling
    controlling: bool,

    /// Número de componentes por flujo (RTP, RTCP, etc.)
    component_count: u8,

    /// Candidatos locales indexados por unique_id
    local_candidates: HashMap<String, Candidate>,

    /// Candidatos remotos indexados por unique_id
    remote_candidates: HashMap<String, Candidate>,

    /// CandidatePairs indexados por unique_id
    pairs: HashMap<String, CandidatePair>,

    /// Canal interno para eventos y comunicación entre hilos ICE
    events: IceChannel,

    /// Listas de comprobación ICE, una por componente
    checklists: HashMap<u8, CheckList>,

    local_credential: IceCredentials,
    remote_credential: Option<IceCredentials>,
}

impl IceAgent {
    /// Crea un nuevo IceAgent vacío
    pub fn new(controlling: bool, component_count: u8, events: IceChannel) -> Self {
        let mut agent = IceAgent {
            state: IceAgentState::Idle,
            controlling,
            component_count,
            local_candidates: HashMap::new(),
            remote_candidates: HashMap::new(),
            pairs: HashMap::new(),
            events,
            checklists: HashMap::new(),
            local_credential: IceCredentials::new(generate_ufrag(), generate_pwd()),
            remote_credential: None,
        };
        let _ = agent.add_check_lists();
        agent
    }

    pub fn set_remote_credential(&mut self, ufrag: String, pwd: String) {
        self.remote_credential = Some(IceCredentials::new(ufrag, pwd));
    }

    /// Agrega un candidato local al HashMap y devuelve referencia
    pub fn add_local_candidate(&mut self, candidate: Candidate) -> &Candidate {
        let id = candidate.unique_id();

        self.local_candidates.entry(id).or_insert(candidate)
    }

    pub fn add_remote_candidate(&mut self, candidate: Candidate) -> &Candidate {
        let id = candidate.unique_id();
        self.remote_candidates.entry(id).or_insert(candidate)
    }

    /// Crea un candidato host a partir de IP y puerto y lo agrega a local_candidates.
    /// Devuelve referencia al candidato insertado.
    pub fn create_and_add_host_candidate_for_component(
        &mut self,
        ip: &str,
        port: u16,
        component: Component,
        socket: UdpSocket,
    ) -> Result<&Candidate, IceError> {
        let max_component_index = self.component_count;
        let comp_index = component.index();
        if comp_index > max_component_index {
            return Err(IceError::InvalidComponentIndex(comp_index as u8));
        }
        let foundation = format!("host-{}-{}-{}", ip, port, component.description());
        let candidate_type = CandidateType::Host;

        let candidate = Candidate::new(
            foundation,
            component,
            CandidateType::Host,
            ip.to_string(),
            port,
            "UDP".to_string(),
            None,
            None,
            0,
            candidate_type.priority(),
            Some(socket),
        );
        Ok(self.add_local_candidate(candidate))
    }

    pub fn gather_host_candidates(&mut self) -> Result<Vec<String>, IceError> {
        self.state = IceAgentState::Gathering;
        let interfaces = gather_host_candidates_from_interfaces()?;
        let mut inserted_ids = Vec::new();

        for (ip, port, component, socket) in interfaces {
            if component.index() as u8 > self.component_count {
                continue;
            }
            let id =
                self.create_and_add_host_candidate_for_component(&ip, port, component, socket)?;
            inserted_ids.push(id.unique_id());
        }

        if !inserted_ids.is_empty() {
            self.state = IceAgentState::Checking;
        } else {
            self.state = IceAgentState::Failed;
        }

        Ok(inserted_ids)
    }

    /// Crea las CheckLists vacías para cada componente válido del agente.
    pub fn add_check_lists(&mut self) -> Result<(), IceError> {
        for i in 0..self.component_count {
            let component = Component::from_index(i)?;

            self.checklists
                .entry(component.index())
                .or_insert_with(|| CheckList::new(component, Vec::new()));
        }
        Ok(())
    }

    pub fn create_pairs(&mut self) -> Result<(), IceError> {
        let mut created = 0usize;
        for (local_id, local) in self.local_candidates.iter() {
            for (remote_id, remote) in self.remote_candidates.iter() {
                let pair_id = make_candidate_pair_id(local_id, remote_id);
                if self.pairs.contains_key(&pair_id) {
                    continue;
                }
                let comp_index = local.component().index();
                let pair = CandidatePair::new(
                    local_id.to_string(),
                    remote_id.to_string(),
                    local,
                    remote,
                    self.controlling,
                );
                let priority = pair.priority();
                let pair_unique_id = pair.unique_id();
                self.pairs.insert(pair_id, pair);

                if let Some(checklist) = self.checklists.get_mut(&comp_index) {
                    checklist.add_pair(pair_unique_id, priority);
                }
                created += 1;
            }
        }
        if created > 0 {
            let _ = self.events.send(IceMessage::CandidatePairsCreated);
        }
        Ok(())
    }

    pub fn start_connectivity_checks(&mut self) -> Result<Vec<IceTransport>, IceError> {
        self.state = IceAgentState::Checking;
        let transports = match run_all_connectivity_checks(
            &self.pairs,
            &mut self.local_candidates,
            &self.remote_candidates,
            self.controlling,
            &mut self.checklists,
        ) {
            Ok(t) => t,
            Err(e) => {
                self.state = IceAgentState::Failed;
                return Err(e);
            }
        };
        if self.checklists.values().all(|cl| cl.is_nominated()) {
            self.state = IceAgentState::Completed;
            Ok(transports)
        } else {
            self.state = IceAgentState::Failed;
            Err(IceError::NominationFailed {
                candidate_pair: "Some components failed".to_string(),
                reason: None,
            })
        }
    }

    pub fn get_local_credential(&self) -> (&String, &String) {
        (
            &self.local_credential.get_ufrag(),
            &self.local_credential.get_pwd(),
        )
    }

    pub fn get_remote_credential(&self) -> (&String, &String) {
        match &self.remote_credential {
            Some(cred) => (cred.get_ufrag(), cred.get_pwd()),
            None => {
                static EMPTY: String = String::new();
                (&EMPTY, &EMPTY)
            }
        }
    }

    /// Devuelve un iterador inmutable sobre los candidatos locales.
    pub fn local_candidates_iter(&self) -> impl Iterator<Item = &Candidate> {
        self.local_candidates.values()
    }

    /// (opcional) Devuelve un iterador inmutable sobre los candidatos remotos.
    pub fn remote_candidates_iter(&self) -> impl Iterator<Item = &Candidate> {
        self.remote_candidates.values()
    }
}

