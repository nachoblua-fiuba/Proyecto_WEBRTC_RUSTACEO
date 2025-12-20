use crate::config::utils::load_int;
use crate::protocol::message::Message;
use crate::signaling_server::errors::ServerError;
use crate::signaling_server::server_entities::{User, UserState};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::Sender;

pub struct ServerState {
    users: HashMap<u64, User>,
    connections: HashMap<u64, Arc<Sender<Message>>>,
    max_users: u64,
    len_users: u64,
}

impl ServerState {
    pub fn new() -> Self {
        Self {
            users: HashMap::new(),
            connections: HashMap::new(),
            max_users: 0,
            len_users: 0,
        }
    }

    pub fn get_user(&self, user_id: u64) -> Option<&User> {
        self.users.get(&user_id)
    }

    pub fn is_user_connected(&self, user_id: u64) -> bool {
        matches!(
            self.get_user(user_id).map(|u| u.get_state()),
            Some(UserState::Connected)
        )
    }

    pub fn set_max_users(&mut self) -> Result<(), ServerError> {
        let users_max = load_int("signaling", "max_users")?;
        self.max_users = users_max;
        Ok(())
    }

    pub fn len(&self) -> u64 {
        self.len_users
    }

    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    pub fn max_users(&self) -> u64 {
        self.max_users
    }

    pub fn server_full(&self) -> bool {
        self.len_users == self.max_users
    }

    /// Devuelve el canal de comunicación (`Sender<Message>`) del usuario dado, si existe.
    pub fn get_connection(&self, user_id: u64) -> Option<&Arc<Sender<Message>>> {
        self.connections.get(&user_id)
    }

    // Métodos de usuarios
    pub fn add_user(&mut self, user: User) {
        self.users.insert(user.get_id(), user);
    }

    pub fn remove_user(&mut self, client_id: u64) {
        self.users.remove(&client_id);
    }

    pub fn get_users(&self) -> impl Iterator<Item = &User> {
        self.users.values()
    }

    pub fn get_id(&self) -> impl Iterator<Item = &u64> {
        self.users.keys()
    }

    pub fn add_connection(&mut self, client_id: u64, tx: Arc<Sender<Message>>) {
        self.connections.insert(client_id, tx);
        self.len_users += 1;
    }

    pub fn remove_connection(&mut self, client_id: u64) {
        self.connections.remove(&client_id);
        self.len_users -= 1;
    }

    // Actualizar estado del usuario
    pub fn set_user_state(&mut self, client_id: u64, state: UserState) {
        if let Some(user) = self.users.get_mut(&client_id) {
            user.set_state(state);
        }
    }

    // Marcar usuario como ocupado al unirse a una llamada
    pub fn mark_user_busy(&mut self, client_id: u64) {
        self.set_user_state(client_id, UserState::Busy);
    }

    // Marcar usuario como disponible al salir de una llamada
    pub fn mark_user_available(&mut self, client_id: u64) {
        self.set_user_state(client_id, UserState::Connected);
    }

    // Marcar usuario como desconectado
    pub fn mark_user_disconnected(&mut self, client_id: u64) {
        self.set_user_state(client_id, UserState::Disconnected);
    }

    pub fn get_connections(&self) -> &HashMap<u64, Arc<Sender<Message>>> {
        &self.connections
    }
}

impl Default for ServerState {
    fn default() -> Self {
        Self::new()
    }
}
