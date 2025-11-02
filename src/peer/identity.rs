/// Representa la identidad de un Peer.
#[derive(Debug)]
#[allow(dead_code)]
pub struct Identity {
    id: String,
    display_name: String,
    password: Option<String>,
    addr: Option<String>,
}

impl Identity {
    /// Crea una nueva identidad.
    pub fn new(id: &str, display_name: &str, password: Option<&str>, addr: Option<&str>) -> Self {
        Identity {
            id: id.to_string(),
            display_name: display_name.to_string(),
            password: password.map(|p| p.to_string()),
            addr: addr.map(|s| s.to_string()),
        }
    }

    /// Método auxiliar para verificar la contraseña (si existe).
    pub fn verify_password(&self, input: &str) -> bool {
        match &self.password {
            Some(p) => p == input,
            None => true, // Si no hay contraseña, siempre válido
        }
    }

    pub fn get_addr(&self) -> Option<&String> {
        self.addr.as_ref()
    }

    pub fn get_id(&self) -> &String {
        &self.id
    }
}
