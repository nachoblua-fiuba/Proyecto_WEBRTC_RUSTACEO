use std::collections::HashMap;
use std::sync::Arc;
use crate::protocol::message::Message;
use crate::signaling_server::server_entities::{User, UserState};
use std::sync::mpsc::Sender;


pub struct ServerState {
    users: HashMap<u64, User>,
    connections: HashMap<u64, Arc<Sender<Message>>>,
    call_peers: HashMap<u64, u64>,
}

impl ServerState {
    pub fn new() -> Self {
        Self {
            users: HashMap::new(),
            connections: HashMap::new(),
            call_peers: HashMap::new(),
        }
    }

    pub fn get_user(&self, user_id: u64) -> Option<&User> {
        self.users.get(&user_id)
    }

    pub fn is_user_connected(&self, user_id: u64) -> bool {
        matches!(self.get_user(user_id).map(|u| u.get_state()), Some(UserState::Connected))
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

    pub fn add_connection(&mut self, client_id: u64, tx: Arc<Sender<Message>>) {
        self.connections.insert(client_id, tx);
    }

    pub fn remove_connection(&mut self, client_id: u64) {
        self.connections.remove(&client_id);
    }
    
    // Llamadas
    pub fn add_call_pair(&mut self, a: u64, b: u64) {
        self.call_peers.insert(a, b);
        self.call_peers.insert(b, a);
    }

    pub fn remove_call_pair(&mut self, user_id: u64) {
        if let Some(peer) = self.call_peers.remove(&user_id) {
            self.call_peers.remove(&peer);

            self.mark_user_available(user_id);
            self.mark_user_available(peer);
        }
    }

    pub fn is_in_call(&self, user_id: u64) -> bool {
    self.call_peers.contains_key(&user_id)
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

}
