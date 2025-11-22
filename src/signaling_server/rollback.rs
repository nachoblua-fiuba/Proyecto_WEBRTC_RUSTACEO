use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock};

pub fn rollback_reply_states(
    state: &Arc<RwLock<ServerState>>,
    caller_id_opt: Option<u64>,
    responder_id_opt: Option<u64>,
) {
    if let (Some(caller_id), Some(responder_id)) = (caller_id_opt, responder_id_opt) {
        if let Ok(mut state_w) = state.write() {
            state_w.mark_user_available(caller_id);
            state_w.mark_user_available(responder_id);
        }
    }
}

pub fn rollback_call(state: &Arc<RwLock<ServerState>>, caller_id: u64) {
    if let Ok(mut state_w) = state.write() {
        state_w.mark_user_available(caller_id);
    }
}

/// Rollback de Answer: ambos usuarios vuelven a connected
pub fn rollback_answer(state: &Arc<RwLock<ServerState>>, caller_id: u64, responder_id: u64) {
    {
        if let Ok(mut state_w) = state.write() {
            state_w.mark_user_available(caller_id);
            state_w.mark_user_available(responder_id);
        }
    }
}
