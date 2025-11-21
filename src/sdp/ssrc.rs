#[derive(Debug, PartialEq, Eq)]
pub struct Ssrc {
    id: u32,
    attribute: String,
    value: String,
}

impl Ssrc {
    /// Crea un nuevo SSRC
    pub fn new(id: u32, attribute: impl Into<String>, value: impl Into<String>) -> Self {
        Ssrc {
            id,
            attribute: attribute.into(),
            value: value.into(),
        }
    }

    /// Devuelve el ID del SSRC
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Devuelve el atributo del SSRC
    pub fn attribute(&self) -> &str {
        &self.attribute
    }

    /// Devuelve el valor del SSRC
    pub fn value(&self) -> &str {
        &self.value
    }
}
