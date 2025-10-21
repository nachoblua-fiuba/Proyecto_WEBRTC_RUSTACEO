use std::collections::HashMap;

use crate::ice::candidate::Candidate;
use crate::ice::check_list::CheckList;
use crate::ice::errors::IceError;
use crate::ice::ice_transport::IceTransport;
use crate::ice::pair::CandidatePair;
use crate::ice::check_controlling::{handle_connectivity_controlling};
use crate::ice::check_controlled::checks_controlled;

pub fn run_all_connectivity_checks(
    pairs: &HashMap<String, CandidatePair>,
    local_candidates: &mut HashMap<String, Candidate>,
    remote_candidates: &HashMap<String, Candidate>,
    controlling: bool,
    checklists: &mut HashMap<u8, CheckList>,
) -> Result<Vec<IceTransport>, IceError> {
    if controlling {
        let mut transports = Vec::new();
        for (component_id, checklist) in checklists.iter_mut() {
            let t = handle_connectivity_controlling(
                *component_id,
                checklist,
                pairs,
                local_candidates,
                remote_candidates,
            )?;
            transports.push(t);
        }
        Ok(transports)
    } else {
        checks_controlled(pairs, local_candidates, remote_candidates, checklists)
    }
}