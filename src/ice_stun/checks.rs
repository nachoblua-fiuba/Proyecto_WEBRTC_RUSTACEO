use crate::ice_stun::check_controlled::run_controlled;
use crate::ice_stun::check_controlling::run_controlling;
use crate::ice_stun::checklist::CheckList;
use crate::ice_stun::errors::IceError;
use crate::ice_stun::ice_transport::IceTransport;
use std::collections::HashMap;

pub fn run_all_connectivity_checks(
    checklists: &mut HashMap<u8, CheckList>,
    controlling: bool,
    local_ufrag: &str,
    remote_ufrag: &str,
    password: &str,
) -> Result<Vec<IceTransport>, IceError> {
    if controlling {
        run_controlling(checklists, local_ufrag, remote_ufrag, password)
    } else {
        run_controlled(checklists, local_ufrag, remote_ufrag, password)
    }
}
