use crate::protocol::message::Message;
use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock};

use crate::signaling_server::utils_state::{
    register_client_connection,
    deregister_client_connection, set_caller_busy,
};

use crate::signaling_server::utils_event::{ 
    parse_user_id_from_payload,
    get_username_password, build_users_payload,
    send_to_target,validate_login, 
    get_ids_and_usernames, verify_users_connected,
};

use crate::signaling_server::process_events::{
    process_reply, process_register, process_answer,
};

use crate::signaling_server::rollback::{
    rollback_answer, rollback_call, rollback_reply_states
};

use crate::protocol::responses::{
    build_register_response, build_login_response, 
    build_logout_response,
    build_base_ack, build_incoming_call,
    build_bye_response,
};

use std::sync::{mpsc::Sender};

pub struct Event {
    message: Message,
    client_id: Option<u64>,
    client_tx: Arc<Sender<Message>>,
}

impl Event {

    pub fn new_from_login_phase(msg: Message, client_tx: Arc<Sender<Message>>) -> Self {
        Event {
            message: msg,
            client_id: None,
            client_tx: client_tx,
        }
    }

    pub fn new_from_client_message(msg: Message, client_id: u64, client_tx: Arc<Sender<Message>>) -> Self {
        Event {
            message: msg,
            client_id: Some(client_id),
            client_tx: client_tx,
        }
    }

    pub fn message(&self) -> &Message {
        &self.message
    }

    pub fn client_id(&self) -> Option<u64> {
        self.client_id
    }

    pub fn client_tx(&self) -> &Arc<Sender<Message>> {
        &self.client_tx
    }

    pub fn execute_login_or_register(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        match self.message.get_type().as_str() {
            "register" => self.execute_register(state),
            "login" => self.execute_login(state),
            _ => self.execute_error(state),
        }
    }

    pub fn execute(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        match self.message.get_type().as_str() {
            "logout" => self.execute_logout(state),
            "users" => self.execute_users(state),
            "call" => self.execute_call(state),
            "reply" => self.execute_reply(state),
            "answer" => self.execute_answer(state),
            "bye" => self.execute_bye(state),
            _ => self.execute_error(state),
        }
    }

    pub fn execute_register(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let (username, password) = match get_username_password(self.message().get_payload()) {
            Ok(data) => data,
            Err(reason) => return build_base_ack(msg_type, "error", reason),
        };

        let result = process_register(state, username, password, msg_type);
        match result {
            Ok(_user_id) => build_register_response(),
            Err(err_msg) => err_msg
        }
    }

    pub fn execute_login(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let (username, password) = match get_username_password(self.message().get_payload()) {
            Ok(data) => data,
            Err(reason) => return build_base_ack(msg_type,"error", reason),
        };
        let user_id = match validate_login(state, username, password) {
            Ok(id) => id,
            Err(err_msg) => return err_msg,
        };
        let mut state_w = match state.write() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack(msg_type, "error","Failed to acquire write lock"),
        };
        register_client_connection(&mut state_w, user_id, &self.client_tx);
        build_login_response(user_id)
    }


    pub fn execute_logout(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let payload = self.message().get_payload();
        let user_id = match parse_user_id_from_payload(payload) {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error","Missing or invalid user id"),
        };

        let mut state_w = match state.write() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack(msg_type, "error","Failed to acquire write lock"),
        };

        deregister_client_connection(&mut state_w, user_id);

        build_logout_response()
    }

    pub fn execute_users(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let state_r = match state.read() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack("users", "error", "Failed to acquire read lock"),
        };
        let users_payload = build_users_payload(&state_r);
        let mut msg = build_base_ack("users", "ok", "");
        msg.extend_payload(users_payload);
        msg
    }

    pub fn execute_call(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type(); // "call"
        let (caller_id, target_id, caller_username, _target_username) =
            match get_ids_and_usernames(self, state, msg_type) {
                Ok(tuple) => tuple,
                Err(msg) => return msg,
            };
        if let Err(msg) = verify_users_connected(state, caller_id, target_id, msg_type) {
            return msg;
        }
        {
            let mut state_w = match state.write() {
                Ok(lock) => lock,
                Err(_) => return build_base_ack(msg_type, "error", "Failed to acquire write lock"),
            };
            set_caller_busy(&mut state_w, caller_id);
        }
        let msg_to_target = build_incoming_call(caller_id, &caller_username);
        let msg_to_caller = build_base_ack(msg_type, "ok", "");
        if let Err(msg) = send_to_target(state, target_id, msg_to_target, msg_type) {
            rollback_call(state, caller_id);
            return msg;
        }
        msg_to_caller
    }

    pub fn execute_reply(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let message = self.message();
        let msg_type = message.get_type();
        let caller_id_opt = message.get("target_id").and_then(|v| v.parse::<u64>().ok());
        let caller_id = match caller_id_opt {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing or invalid target_id"),
        };
        let responder_id_opt = self.client_id();
        let responder_id = match responder_id_opt {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing responder_id"),
        };
        let sdp = message.get("sdp").map(|s| s.as_str()).unwrap_or("");
        if let Err(err_msg) = process_reply(state, caller_id, responder_id, sdp, msg_type) {
            rollback_reply_states(state, Some(caller_id), Some(responder_id));
            return err_msg;
        }
        build_base_ack(msg_type, "ok", "")
    }

    pub fn execute_answer(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let caller_id = match self.message().get("target_id").and_then(|v| v.parse::<u64>().ok()) {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing or invalid target_id"),
        };
        let responder_id = match self.client_id() {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing responder id"),
        };
        let sdp = match self.message().get("sdp") {
            Some(val) => val.as_str(),
            None => "",
        };
        match process_answer(state, caller_id, responder_id, sdp, msg_type) {
            Ok(()) => {
                if let Ok(mut st) = state.write() {
                    st.add_call_pair(caller_id, responder_id);
                }
                build_base_ack(msg_type, "ok", "")
            }
            Err(msg) => {
                rollback_answer(state, caller_id, responder_id);
                msg
            }
        }
    }

    pub fn execute_bye(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let user_id = match self.client_id() {
            Some(id) => id,
            None => return build_bye_response("error", "Missing user id"),
        };
        let mut guard = match state.write() {
            Ok(g) => g,
            Err(_) => return build_bye_response("error", "server_state_corrupted"),
        };
        guard.mark_user_available(user_id);
        build_bye_response("ok", "")
    }

    pub fn execute_error(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement fallback error logic");
    }
}
