pub struct IceCredentials {
    ufrag: String,
    pwd: String,
}

impl IceCredentials {
    pub fn new(ufrag: String, pwd: String) -> Self {
        IceCredentials { ufrag, pwd }
    }

    pub fn change_credential(&mut self, ufrag: String, pwd: String) {
        self.ufrag = ufrag;
        self.pwd = pwd;
    }

    pub fn get_pwd(&self) -> &String {
        &self.pwd
    }

    pub fn get_ufrag(&self) -> &String {
        &self.ufrag
    }
}
