use crate::protocol::message::Message;
use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock};

use crate::signaling_server::utils_state::{
    add_new_user_locked,
    persist_user_or_rollback, register_client_connection,
    deregister_client_connection, set_caller_busy,
};

use crate::signaling_server::utils_event::{ 
    parse_user_id_from_payload,
    get_username_password, build_users_payload,
    send_to_target, check_username_available,
    validate_login, get_ids_and_usernames, verify_users_connected,
};

use crate::protocol::responses::{
    build_register_response, build_login_response, 
    build_logout_response,
    build_base_ack, build_incoming_call,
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
            "result" => self.execute_result(state),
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
        if let Err(err_msg) = check_username_available(state, username, msg_type) {
            return err_msg;
        }
        let mut state_w = match state.write() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack(msg_type, "error", "Failed to acquire write lock"),
        };
        let user_id = add_new_user_locked(&mut state_w, username, password);
        if !persist_user_or_rollback(&mut state_w, user_id, |_| {}) {
            return build_base_ack(msg_type, "error", "Failed to persist user");
        }
        build_register_response()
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
            return msg;
        }
        msg_to_caller
    }

    pub fn execute_reply(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement reply logic");
    }

    pub fn execute_answer(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement answer logic");
    }

    pub fn execute_result(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement result logic");
    }

    pub fn execute_bye(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement bye logic");
    }

    pub fn execute_error(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        todo!("Implement fallback error logic");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};
    use std::sync::mpsc::{self, Sender};
    use crate::signaling_server::server_entities::User;
    use crate::signaling_server::utils_state::next_available_user_id;
    use crate::signaling_server::server_entities::UserState;

    // ----------------------------
    // Helpers para tests
    // ----------------------------

    fn test_state() -> Arc<RwLock<ServerState>> {
        Arc::new(RwLock::new(ServerState::new()))
    }

    fn test_channel() -> Arc<Sender<Message>> {
        let (tx, _rx) = mpsc::channel::<Message>();
        Arc::new(tx)
    }

    /// Crea usuario *sin tocar archivos*
    fn add_user_for_test(state: &mut ServerState, username: &str, password: &str) -> u64 {
        let id = next_available_user_id(state);  
        let user = User::new(id, username.into(), password.into());
        state.add_user(user);
        id
    }

    // Construye payload en HashMap
    fn payload(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        let mut map = HashMap::new();
        for (k, v) in pairs {
            map.insert((*k).into(), (*v).into());
        }
        map
    }

    fn setup_server_with_users() -> (Arc<RwLock<ServerState>>, mpsc::Receiver<Message>) {
        let mut state = ServerState::new();

        // Usuario 1
        let mut user1 = User::new(1, "alice".to_string(), "pass".to_string());
        user1.set_state(UserState::Connected);
        state.add_user(user1);

        // Usuario 2
        let mut user2 = User::new(2, "bob".to_string(), "pass".to_string());
        user2.set_state(UserState::Connected);
        state.add_user(user2);

        // Canal de Alice
        let (tx1, _rx1) = mpsc::channel::<Message>();
        state.add_connection(1, Arc::new(tx1));

        // Canal de Bob
        let (tx2, rx2) = mpsc::channel::<Message>();
        state.add_connection(2, Arc::new(tx2));

        // Mantener vivo solo el receiver de Bob (el caller no importa)
        (Arc::new(RwLock::new(state)), rx2)
    }

    // =============================================
    // ===============   TESTS   ====================
    // =============================================

    #[test]
    fn test_execute_register_success() {
        let state = test_state();

        let msg = Message::from_parts("register", payload(&[
            ("username", "alice"),
            ("password", "password"),
        ]));

        let (tx, _rx) = mpsc::channel();
        let event = Event::new_from_login_phase(msg, Arc::new(tx));

        let response = event.execute_register(&state);

        assert_eq!(response.get_type(), "register");

        let state_r = state.read().unwrap();
        assert!(state_r.get_users().any(|u| u.get_username() == "alice"));
    }

    #[test]
    fn test_execute_register_missing_payload() {
        let state = test_state();

        let msg = Message::from_parts("register", HashMap::new());

        let (tx, _rx) = mpsc::channel();
        let event = Event::new_from_login_phase(msg, Arc::new(tx));

        let response = event.execute_register(&state);

        assert_eq!(response.get_type(), "error");
        assert!(response.get_payload().contains_key("status"));
    }

    #[test]
    fn test_execute_login_success() {
        let state = test_state();

        {
            let mut w = state.write().unwrap();
            add_user_for_test(&mut w, "bob", "123");
        }

        let msg = Message::from_parts("login", payload(&[
            ("username", "bob"),
            ("password", "123"),
        ]));

        let (tx, _rx) = mpsc::channel();
        let event = Event::new_from_login_phase(msg, Arc::new(tx));

        let response = event.execute_login(&state);

        assert_eq!(response.get_type(), "login");
    }

    #[test]
    fn test_execute_login_wrong_password() {
        let state = test_state();

        {
            let mut w = state.write().unwrap();
            add_user_for_test(&mut w, "bob", "123");
        }

        let msg = Message::from_parts("login", payload(&[
            ("username", "bob"),
            ("password", "wrong"),
        ]));

        let (tx, _rx) = mpsc::channel();
        let event = Event::new_from_login_phase(msg, Arc::new(tx));

        let response = event.execute_login(&state);

        assert_eq!(response.get_type(), "error");
        assert_eq!(response.get_payload()["reason"], "Invalid password");
    }

    #[test]
    fn test_logout_success() {
        let state = test_state();
        let tx = test_channel();

        {
            let mut w = state.write().unwrap();
            let alice = add_user_for_test(&mut w, "alice", "123");
            w.add_connection(alice, tx.clone()); // stub para el test
        }

        let msg = Message::from_parts("logout", payload(&[("id", "1")]));

        let event = Event::new_from_client_message(msg, 1, tx.clone());

        let response = event.execute_logout(&state);

        assert_eq!(response.get_type(), "logout");
        assert_eq!(response.get_payload()["id"], "1");

        let r = state.read().unwrap();
        assert!(r.get_connection(1).is_none());
    }

    #[test]
    fn test_execute_call_success() {
        let (state, _rx_target) = setup_server_with_users();

        let (tx, _rx) = mpsc::channel::<Message>();

        let mut payload = std::collections::HashMap::new();
        payload.insert("target_id".to_string(), "2".to_string());

        let event = Event::new_from_client_message(
            Message::from_parts("call", payload),
            1,
            Arc::new(tx),
        );

        let response = event.execute_call(&state);

        assert_eq!(response.get_type(), "call_ack");

        let state_r = state.read().unwrap();
        let caller = state_r.get_user(1).unwrap();
        assert_eq!(*caller.get_state(), UserState::Busy);
    }

    #[test]
    fn test_execute_call_target_not_connected() {
        let (state, _rx_target) = setup_server_with_users();

        // Desconectamos al target
        {
            let mut state_w = state.write().unwrap();
            state_w.mark_user_disconnected(2);
        }

        // Canal del caller
        let (tx, _rx) = mpsc::channel::<Message>();

        // Mensaje de llamada
        let mut payload = std::collections::HashMap::new();
        payload.insert("target_id".to_string(), "2".to_string());

        let event = Event::new_from_client_message(
            Message::from_parts("call", payload),
            1,
            Arc::new(tx),
        );

        let response = event.execute_call(&state);

        assert_eq!(response.get_type(), "error");
        assert_eq!(
            response.get_payload().get("reason").unwrap(),
            "Target not connected"
        );
    }

    #[test]
    fn test_execute_users() {
        let (state, _rx_target) = setup_server_with_users();

        let (tx, _rx) = mpsc::channel::<Message>();

        let event = Event::new_from_client_message(
            Message::from_parts("users", std::collections::HashMap::new()),
            1,
            Arc::new(tx),
        );

        let msg = event.execute_users(&state);

        assert_eq!(msg.get_type(), "users");
        let payload = msg.get_payload();
        assert!(payload.contains_key("1"));
        assert!(payload.contains_key("2"));
        assert_eq!(payload.get("1").unwrap(), "alice:connected");
        assert_eq!(payload.get("2").unwrap(), "bob:connected");
    }
}
