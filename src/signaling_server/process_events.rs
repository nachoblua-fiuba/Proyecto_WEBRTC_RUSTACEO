use crate::protocol::message::Message;
use crate::protocol::responses::build_base_ack;
use crate::protocol::responses::{build_incoming_answer, build_incoming_reply};
use crate::signaling_server::rollback::rollback_answer;
use crate::signaling_server::server_entities::UserState;
use crate::signaling_server::server_state::ServerState;
use crate::signaling_server::utils_event::{
    check_username_available, get_username_locked, notify_target_user, update_users_states,
    validate_users,
};
use crate::signaling_server::utils_state::{add_new_user_locked, persist_user_or_rollback};
use std::sync::{Arc, RwLock};

pub fn process_register(
    state: &Arc<RwLock<ServerState>>,
    username: &str,
    password: &str,
    msg_type: &str,
) -> Result<u64, Message> {
    check_username_available(state, username, msg_type)?;
    let mut state_w = state
        .write()
        .map_err(|_| build_base_ack(msg_type, "error", "Failed to acquire write lock"))?;
    let user_id = add_new_user_locked(&mut state_w, username, password);
    if !persist_user_or_rollback(&mut state_w, user_id) {
        state_w.remove_user(user_id);
        return Err(build_base_ack(msg_type, "error", "Failed to persist user"));
    }

    Ok(user_id)
}

pub fn process_reply(
    state: &Arc<RwLock<ServerState>>,
    caller_id: u64,
    responder_id: u64,
    sdp: &str,
    msg_type: &str,
) -> Result<(), Message> {
    validate_users(
        state,
        (caller_id, UserState::Busy),
        (responder_id, UserState::Connected),
        msg_type,
    )?;
    let caller_state = if sdp.is_empty() {
        UserState::Connected
    } else {
        UserState::Busy
    };
    let responder_state = if sdp.is_empty() {
        UserState::Connected
    } else {
        UserState::Busy
    };
    update_users_states(
        state,
        (caller_id, caller_state),
        (responder_id, responder_state),
    )?;
    let responder_username = get_username_locked(state, responder_id)?;
    notify_target_user(state, caller_id, msg_type, || {
        build_incoming_reply(sdp, &responder_username)
    })?;
    Ok(())
}

pub fn process_answer(
    state: &Arc<RwLock<ServerState>>,
    caller_id: u64,
    responder_id: u64,
    sdp: &str,
    msg_type: &str,
) -> Result<(), Message> {
    validate_users(
        state,
        (caller_id, UserState::Busy),
        (responder_id, UserState::Busy),
        msg_type,
    )?;
    if sdp.is_empty() {
        rollback_answer(state, caller_id, responder_id);
        let _ = notify_target_user(state, responder_id, msg_type, || build_incoming_answer(""));
        return Err(build_base_ack(msg_type, "error", "Call rejected"));
    }
    notify_target_user(state, responder_id, msg_type, || build_incoming_answer(sdp))?;

    Ok(())
}

pub fn process_timeout(
    state: &Arc<RwLock<ServerState>>,
    my_id: u64,
    target_id: u64,
    msg_type: &str,
) -> Result<(), Message> {
    let target_username = get_username_locked(state, target_id)?;
    let mut state_w = match state.write() {
        Ok(lock) => lock,
        Err(_) => {
            return Err(build_base_ack(
                msg_type,
                "error",
                "Failed to acquire write lock",
            ));
        }
    };
    if let Some(user) = state_w.get_user(target_id) {
        if user.is_diconnected() {
            state_w.mark_user_available(my_id);
        }
    }
    let notify = if let Some(user) = state_w.get_user(target_id) {
        if user.is_busy() {
            state_w.mark_user_available(my_id);
            state_w.mark_user_available(target_id);
            true
        } else {
            false
        }
    } else {
        false
    };
    drop(state_w);
    if notify {
        let _ = notify_target_user(state, target_id, msg_type, || {
            build_incoming_reply("", &target_username)
        })?;
    }
    Ok(())
}
