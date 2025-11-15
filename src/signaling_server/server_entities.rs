#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserState {
    Connected,
    Disconnected,
    Busy,
}

#[derive(Debug, Clone)]
pub struct User {
    client_id: u64,
    username: String,
    state: UserState,
    password: String,
}

impl User {
    pub fn new(client_id: u64, username: String, password: String) -> Self {
        Self {
            client_id,
            username,
            state: UserState::Disconnected,
            password,
        }
    }

    pub fn get_id(&self) -> u64 {
        self.client_id
    }

    pub fn get_username(&self) -> &String {
        &self.username
    }

    pub fn get_state(&self) -> &UserState {
        &self.state
    }

    pub fn is_busy(&self) -> bool {
        matches!(self.state, UserState::Busy)
    }

    pub fn get_password(&self) -> &String {
        &self.password
    }

    pub fn set_state(&mut self, new_state: UserState) {
        self.state = new_state;
    }

    pub fn is_available(&self) -> bool {
        matches!(self.state, UserState::Connected)
    }

    pub fn is_diconnected(&self) -> bool {
        matches!(self.state, UserState::Disconnected)
    }
}

