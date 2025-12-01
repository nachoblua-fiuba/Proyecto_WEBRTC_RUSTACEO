use std::net::SocketAddr;

pub struct IncomingMsg {
    /// Socket local que recibió el mensaje
    socket_local: SocketAddr,

    /// Dirección remota desde donde llegó el mensaje
    src: SocketAddr,

    /// Prioridad del candidato remoto, usada para identificar el par
    priority: u32,

    /// Indica si se pidió nominar el par (UseCandidate = true)
    use_candidate: bool,
}

impl IncomingMsg {
    /// Constructor para IncomingMsg
    pub fn new(
        socket_local: SocketAddr,
        src: SocketAddr,
        priority: u32,
        use_candidate: bool,
    ) -> Self {
        Self {
            socket_local,
            src,
            priority,
            use_candidate,
        }
    }

    /// Devuelve el socket local que recibió el mensaje
    pub fn socket_local(&self) -> SocketAddr {
        self.socket_local
    }

    /// Devuelve la dirección remota del mensaje
    pub fn src(&self) -> SocketAddr {
        self.src
    }

    /// Devuelve la prioridad del candidato remoto
    pub fn priority(&self) -> u32 {
        self.priority
    }

    /// Indica si el mensaje tiene UseCandidate = true
    pub fn use_candidate(&self) -> bool {
        self.use_candidate
    }
}
