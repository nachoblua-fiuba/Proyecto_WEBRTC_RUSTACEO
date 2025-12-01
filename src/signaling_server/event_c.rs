use crate::protocol::message::Message;
use crate::signaling_server::server_state::ServerState;
use std::sync::{Arc, RwLock};

use crate::signaling_server::utils_state::{
    deregister_client_connection, register_client_connection, set_caller_busy,
};

use crate::signaling_server::utils_event::{
    build_users_payload, get_ids_and_usernames, get_username_password, parse_user_id_from_payload,
    send_to_target, validate_login, verify_users_connected,
};

use crate::signaling_server::process_events::{process_answer, process_register, 
    process_reply, process_timeout};

use crate::signaling_server::rollback::{rollback_answer, rollback_call, rollback_reply_states};

use crate::protocol::responses::{
    build_base_ack, build_bye_response, build_incoming_call, build_login_response,
    build_logout_response, build_register_response,
};

use std::sync::mpsc::Sender;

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
            client_tx,
        }
    }

    pub fn new_from_client_message(
        msg: Message,
        client_id: u64,
        client_tx: Arc<Sender<Message>>,
    ) -> Self {
        Event {
            message: msg,
            client_id: Some(client_id),
            client_tx,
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
            "timeout" => self.execute_timeout(state),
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
        println!("process_register result: {:?}", result);
        match result {
            Ok(_user_id) => build_register_response(),
            Err(err_msg) => err_msg,
        }
    }

    pub fn execute_login(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let (username, password) = match get_username_password(self.message().get_payload()) {
            Ok(data) => data,
            Err(reason) => return build_base_ack(msg_type, "error", reason),
        };
        let user_id = match validate_login(state, username, password) {
            Ok(id) => id,
            Err(err_msg) => return err_msg,
        };
        let mut state_w = match state.write() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack(msg_type, "error", "Failed to acquire write lock"),
        };
        register_client_connection(&mut state_w, user_id, &self.client_tx);
        build_login_response(user_id)
    }

    pub fn execute_logout(&self, state: &Arc<RwLock<ServerState>>) -> Message {
        let msg_type = self.message().get_type();
        let payload = self.message().get_payload();
        let user_id = match parse_user_id_from_payload(payload) {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing or invalid user id"),
        };

        let mut state_w = match state.write() {
            Ok(lock) => lock,
            Err(_) => return build_base_ack(msg_type, "error", "Failed to acquire write lock"),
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
        let responder_id = match self
            .message()
            .get("target_id")
            .and_then(|v| v.parse::<u64>().ok())
        {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing or invalid target_id"),
        };
        let caller_id = match self.client_id() {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing responder id"),
        };
        let sdp = match self.message().get("sdp") {
            Some(val) => val.as_str(),
            None => "",
        };
        match process_answer(state, caller_id, responder_id, sdp, msg_type) {
            Ok(()) => build_base_ack(msg_type, "ok", ""),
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

    pub fn execute_timeout(&self, state: &Arc<RwLock<ServerState>>) -> Message {

        let message = self.message();
        let msg_type = message.get_type();
        let target_id_opt = message.get("target_id").and_then(|v| v.parse::<u64>().ok());
        let target_id = match target_id_opt {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing or invalid target_id"),
        };
        let my_id_id = match self.client_id() {
            Some(id) => id,
            None => return build_base_ack(msg_type, "error", "Missing user id"),
        };
        if let Err(err_msg) = process_timeout(state, my_id_id, target_id, msg_type) {
            return err_msg;
        };
        build_base_ack("timeout", "ok", "")
    }

    pub fn execute_error(&self, _state: &Arc<RwLock<ServerState>>) -> Message {
        build_base_ack("error", "error", "Invalid type")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::message::Message;
    use crate::protocol::senders::{
        build_answer_message, build_call_message, build_logout_message,
        build_register_login_message, build_reply_message, build_users_message,
    };
    use crate::signaling_server::server_entities::{User, UserState};
    use crate::signaling_server::server_state::ServerState;
    use std::sync::mpsc;
    use std::sync::{Arc, RwLock};

    fn make_state_with_user(id: u64, username: &str) -> Arc<RwLock<ServerState>> {
        let state = Arc::new(RwLock::new(ServerState::new()));

        {
            // Scope para liberar `state_w` antes de devolver `state`
            let mut state_w = state.write().unwrap();
            state_w.add_user(User::new(id, username.to_string(), "pass".to_string()));
        }

        state
    }

    fn make_state_with_user_busy(id: u64, username: &str) -> Arc<RwLock<ServerState>> {
        let state = Arc::new(RwLock::new(ServerState::new()));

        {
            let mut state_w = state.write().unwrap();
            state_w.add_user(User::new(id, username.to_string(), "pass".to_string()));
            state_w.mark_user_busy(id); // el BYE libera un usuario ocupado
        }

        state
    }

    fn make_state_with_two_busy_users(
        caller_id: u64,
        responder_id: u64,
    ) -> Arc<RwLock<ServerState>> {
        let state = Arc::new(RwLock::new(ServerState::new()));
        {
            let mut state_w = state.write().unwrap();
            state_w.add_user(User::new(caller_id, "caller".into(), "pass".into()));
            state_w.add_user(User::new(responder_id, "responder".into(), "pass".into()));
            state_w.mark_user_busy(caller_id);
            state_w.mark_user_busy(responder_id);
        }
        state
    }

    #[test]
    fn test_execute_login_success() {
        let user_id = 1;
        let username = "alice";
        let password = "pass";

        // 1. Estado con un usuario
        let state = make_state_with_user(user_id, username);

        // 2. Canal simulado
        let (tx, _rx) = mpsc::channel::<Message>();
        let client_tx = Arc::new(tx);

        // 3. Crear mensaje de login
        let msg = build_register_login_message(username, password, "login");
        let event = Event::new_from_client_message(msg, user_id, Arc::clone(&client_tx));

        // 4. Ejecutar login
        let response = event.execute_login(&state);

        // 5. Verificar resultado
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("id").unwrap(), &user_id.to_string());

        // 6. Opcional: verificar que la conexión fue registrada
        let state_r = state.read().unwrap();
        let user = state_r.get_user(user_id).expect("User should exist");
        assert!(user.is_available());
    }

    #[test]
    fn test_execute_logout_success() {
        let user_id = 1;
        let username = "alice";

        // 1. Crear estado con un usuario registrado y conectado
        let state = make_state_with_user(user_id, username);
        {
            let mut state_w = state.write().unwrap();
            // Simulamos que está conectado registrando un client_tx cualquiera
            let (_tx, _rx) = mpsc::channel::<Message>();
            state_w.add_connection(user_id, Arc::new(_tx));
        }

        // 2. Crear mensaje de logout
        let msg = build_logout_message(user_id);
        let (_tx, _rx) = mpsc::channel::<Message>();
        let client_tx = Arc::new(_tx);
        let event = Event::new_from_client_message(msg, user_id, Arc::clone(&client_tx));

        // 3. Ejecutar logout
        let response = event.execute_logout(&state);

        // 4. Verificar respuesta
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("command").unwrap(), "logout");

        // 5. Verificar que la conexión fue removida
        let state_r = state.read().unwrap();
        let user = state_r.get_user(user_id).expect("User should exist");
        assert!(user.is_diconnected());
    }

    #[test]
    fn test_execute_users() {
        use std::sync::{Arc, RwLock, mpsc};

        // 1. Crear estado con 3 usuarios en distintos estados
        let state = Arc::new(RwLock::new(ServerState::new()));
        {
            let mut state_w = state.write().unwrap();
            let mut user1 = User::new(1, "alice".to_string(), "pass".to_string());
            user1.set_state(UserState::Connected);
            state_w.add_user(user1);

            let mut user2 = User::new(2, "bob".to_string(), "pass".to_string());
            user2.set_state(UserState::Disconnected);
            state_w.add_user(user2);

            let mut user3 = User::new(3, "carol".to_string(), "pass".to_string());
            user3.set_state(UserState::Busy);
            state_w.add_user(user3);
        }

        // 2. Crear Event para solicitar users
        let (_tx, _rx) = mpsc::channel::<Message>();
        let client_tx = Arc::new(_tx);
        let msg = build_users_message(0); // id no importa para este test
        let event = Event::new_from_client_message(msg, 0, Arc::clone(&client_tx));

        // 3. Ejecutar execute_users
        let response = event.execute_users(&state);

        // 4. Verificar respuesta
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("command").unwrap(), "users");

        let payload = &response.get_payload();
        assert_eq!(payload.get("1").unwrap(), "alice:connected");
        assert_eq!(payload.get("2").unwrap(), "bob:disconnected");
        assert_eq!(payload.get("3").unwrap(), "carol:busy");
    }

    #[test]
    fn test_execute_call_success() {
        use std::sync::{Arc, RwLock, mpsc};

        // 1. Crear estado con dos usuarios conectados
        let state = Arc::new(RwLock::new(ServerState::new()));

        let (caller_tx, _caller_rx) = mpsc::channel::<Message>();
        let (target_tx, target_rx) = mpsc::channel::<Message>();

        {
            let mut state_w = state.write().unwrap();

            let mut caller = User::new(1, "alice".to_string(), "pass".to_string());
            caller.set_state(UserState::Connected);
            state_w.add_user(caller);
            state_w.add_connection(1, Arc::new(caller_tx));

            let mut target = User::new(2, "bob".to_string(), "pass".to_string());
            target.set_state(UserState::Connected);
            state_w.add_user(target);
            state_w.add_connection(2, Arc::new(target_tx));
        }

        // 2. Crear mensaje de call de alice a bob
        let msg = build_call_message(1, 2);
        let (_tx_dummy, _rx_dummy) = mpsc::channel::<Message>();
        let client_tx = Arc::new(_tx_dummy);
        let event = Event::new_from_client_message(msg, 1, Arc::clone(&client_tx));

        // 3. Ejecutar execute_call
        let response = event.execute_call(&state);

        // 4. Verificar respuesta al caller
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("command").unwrap(), "call");

        // 5. Verificar que el target recibió el mensaje
        let received_msg = target_rx
            .try_recv()
            .expect("Target should have received a call");
        assert_eq!(received_msg.get("command").unwrap(), "call");
        assert_eq!(received_msg.get("id").unwrap(), "1"); // id del caller
        assert_eq!(received_msg.get("username").unwrap(), "alice");

        // 6. Verificar que el caller quedó en estado Busy
        let state_r = state.read().unwrap();
        let caller = state_r.get_user(1).unwrap();
        assert_eq!(*caller.get_state(), UserState::Busy);
    }

    #[test]
    fn test_execute_reply_success() {
        use std::sync::{Arc, RwLock, mpsc};

        // 1. Crear estado con dos usuarios
        let state = Arc::new(RwLock::new(ServerState::new()));

        let (caller_tx, caller_rx) = mpsc::channel::<Message>();
        let (responder_tx, _responder_rx) = mpsc::channel::<Message>();

        {
            let mut state_w = state.write().unwrap();

            let mut caller = User::new(1, "alice".to_string(), "pass".to_string());
            caller.set_state(UserState::Busy);
            state_w.add_user(caller);
            state_w.add_connection(1, Arc::new(caller_tx));

            let mut responder = User::new(2, "bob".to_string(), "pass".to_string());
            responder.set_state(UserState::Connected);
            state_w.add_user(responder);
            state_w.add_connection(2, Arc::new(responder_tx));
        }

        // 2. Crear mensaje de reply de bob a alice con SDP
        let sdp = "fake_sdp";
        let msg = build_reply_message(1, 2, sdp);
        let client_tx_dummy = Arc::new(mpsc::channel::<Message>().0);
        let event = Event::new_from_client_message(msg, 2, Arc::clone(&client_tx_dummy));

        // 3. Ejecutar execute_reply
        let response = event.execute_reply(&state);

        // 4. Verificar respuesta
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("command").unwrap(), "reply");

        // 5. Verificar que el caller recibió el mensaje
        let received_msg = caller_rx.try_recv().expect("Caller should receive reply");
        assert_eq!(received_msg.get("command").unwrap(), "reply");
        assert_eq!(received_msg.get("sdp").unwrap(), sdp);
        assert_eq!(received_msg.get("username").unwrap(), "bob");

        // 6. Verificar estados
        let state_r = state.read().unwrap();
        let caller = state_r.get_user(1).unwrap();
        let responder = state_r.get_user(2).unwrap();
        assert_eq!(*caller.get_state(), UserState::Busy); // porque hubo SDP
        assert_eq!(*responder.get_state(), UserState::Busy);
    }

    #[test]
    fn test_execute_reply_reject() {
        use std::sync::{Arc, RwLock, mpsc};

        // 1. Crear estado con dos usuarios
        let state = Arc::new(RwLock::new(ServerState::new()));

        let (caller_tx, caller_rx) = mpsc::channel::<Message>();
        let (responder_tx, _responder_rx) = mpsc::channel::<Message>();

        {
            let mut state_w = state.write().unwrap();

            let mut caller = User::new(1, "alice".to_string(), "pass".to_string());
            caller.set_state(UserState::Busy);
            state_w.add_user(caller);
            state_w.add_connection(1, Arc::new(caller_tx));

            let mut responder = User::new(2, "bob".to_string(), "pass".to_string());
            responder.set_state(UserState::Connected);
            state_w.add_user(responder);
            state_w.add_connection(2, Arc::new(responder_tx));
        }

        // 2. Crear mensaje de reply con SDP vacío (rechazo)
        let msg = build_reply_message(1, 2, ""); // SDP vacío
        let client_tx_dummy = Arc::new(mpsc::channel::<Message>().0);
        let event = Event::new_from_client_message(msg, 2, Arc::clone(&client_tx_dummy));

        // 3. Ejecutar execute_reply
        let response = event.execute_reply(&state);

        // 4. Verificar respuesta
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("command").unwrap(), "reply");

        // 5. Verificar que el caller recibió el mensaje
        let received_msg = caller_rx.try_recv().expect("Caller should receive reply");
        assert_eq!(received_msg.get("command").unwrap(), "reply");
        assert_eq!(received_msg.get("sdp").unwrap(), "");
        assert_eq!(received_msg.get("username").unwrap(), "bob");

        // 6. Verificar estados
        let state_r = state.read().unwrap();
        let caller = state_r.get_user(1).unwrap();
        let responder = state_r.get_user(2).unwrap();
        assert_eq!(*caller.get_state(), UserState::Connected); // porque SDP vacío
        assert_eq!(*responder.get_state(), UserState::Connected); // sigue ocupado procesando
    }

    #[test]
    fn test_execute_answer_success() {
        use std::sync::{Arc, RwLock, mpsc};

        let caller_id = 1;
        let responder_id = 2;

        // 1. Crear estado con dos usuarios
        let state = Arc::new(RwLock::new(ServerState::new()));

        // Canales para simular las conexiones
        let (caller_tx, _caller_rx) = mpsc::channel::<Message>();
        let (responder_tx, responder_rx) = mpsc::channel::<Message>();

        {
            let mut state_w = state.write().unwrap();

            // Usuario caller (quien enviará el answer)
            let mut caller = User::new(caller_id, "alice".to_string(), "pass".to_string());
            caller.set_state(UserState::Busy); // caller ya estaba en Busy (llamó)
            state_w.add_user(caller);
            state_w.add_connection(caller_id, Arc::new(caller_tx));

            // Usuario responder (quien debe recibir el answer)
            let mut responder = User::new(responder_id, "bob".to_string(), "pass".to_string());
            responder.set_state(UserState::Busy); // responder también Busy (contestó)
            state_w.add_user(responder);
            state_w.add_connection(responder_id, Arc::new(responder_tx));
        }

        // 2. Crear mensaje de answer: quien envía es el caller, target es el responder
        let sdp_answer = "fake_sdp_answer";
        let msg = build_answer_message(caller_id, responder_id, sdp_answer);

        // El Event simula que el cliente conectado que envía el mensaje es el caller.
        let client_tx_dummy = Arc::new(mpsc::channel::<Message>().0); // dummy tx para el Event
        let event = Event::new_from_client_message(msg, caller_id, Arc::clone(&client_tx_dummy));

        // 3. Ejecutar execute_answer
        let response = event.execute_answer(&state);

        // 4. Verificar respuesta ACK
        assert_eq!(response.get("command").unwrap(), "answer");
        assert_eq!(response.get("status").unwrap(), "ok");

        // 5. Verificar que el RESPONDER recibió el mensaje (answer)
        let received_msg = responder_rx
            .try_recv()
            .expect("Responder should receive answer");
        assert_eq!(received_msg.get("command").unwrap(), "answer");
        assert_eq!(received_msg.get("sdp").unwrap(), sdp_answer);

        // 6. Verificar estados de usuarios siguen siendo Busy
        let state_r = state.read().unwrap();
        let caller = state_r.get_user(caller_id).unwrap();
        let responder = state_r.get_user(responder_id).unwrap();
        assert_eq!(*caller.get_state(), UserState::Busy);
        assert_eq!(*responder.get_state(), UserState::Busy);
    }

    #[test]
    fn test_execute_answer_rejected() {
        let caller_id = 1;
        let responder_id = 2;

        let state = make_state_with_two_busy_users(caller_id, responder_id);

        let (_tx, _rx) = mpsc::channel::<Message>();
        let client_tx = Arc::new(_tx);

        // SDP vacío significa rechazo
        let msg = build_answer_message(responder_id, caller_id, "");
        let event = Event::new_from_client_message(msg, responder_id, Arc::clone(&client_tx));

        let response = event.execute_answer(&state);

        assert_eq!(response.get("status").unwrap(), "error");
        assert_eq!(response.get("command").unwrap(), "answer");

        let state_r = state.read().unwrap();
        let caller = state_r.get_user(caller_id).unwrap();
        let responder = state_r.get_user(responder_id).unwrap();

        // Ambos deberían volver a Connected
        assert_eq!(*caller.get_state(), UserState::Connected);
        assert_eq!(*responder.get_state(), UserState::Connected);
    }

    #[test]
    fn test_execute_bye_success() {
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::sync::mpsc;

        let user_id = 42;

        // Estado previamente en Busy
        let state = make_state_with_user_busy(user_id, "test");

        // canal ficticio de tests
        let (tx, _rx) = mpsc::channel::<Message>();
        let tx = Arc::new(tx);

        // Mensaje "bye" enviado por el cliente
        let msg = Message::from_parts(
            "bye",
            HashMap::from([("id".to_string(), user_id.to_string())]),
        );

        let event = Event::new_from_client_message(msg, user_id, Arc::clone(&tx));

        // Ejecutar bye
        let response = event.execute_bye(&state);

        // Verificar ACK
        assert_eq!(response.get("command").unwrap(), "bye");
        assert_eq!(response.get("status").unwrap(), "ok");
        assert_eq!(response.get("reason").unwrap(), "");

        // Verificar que el usuario queda Available
        let guard = state.read().unwrap();
        let user = guard.get_user(user_id).unwrap();
        assert_eq!(*user.get_state(), UserState::Connected);
    }
}
