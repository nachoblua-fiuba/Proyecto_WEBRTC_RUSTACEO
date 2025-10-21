// state.rs

/// Estado de un par candidato en ICE
#[derive(Debug, Eq, PartialEq)]
pub enum CandidatePairState {
    /// El par fue creado pero aún no se ha probado
    Pending,
    /// Se está realizando un connectivity check sobre este par
    InProgress,
    /// El connectivity check fue exitoso
    Valid,
    /// El connectivity check falló
    Failed,
    /// Este par fue nominado como ruta activa
    Nominated,
    /// Par congelado, no se probará hasta que cambien prioridades o eventos ICE
    Frozen,
}

/// Estado global del agente ICE
#[derive(Debug, Eq, PartialEq)]
pub enum IceAgentState {
    /// El agente está inicializado pero no comenzó el gathering
    Idle,
    /// Recolectando candidatos locales (host, STUN, TURN)
    Gathering,
    /// Realizando connectivity checks sobre pares candidato
    Checking,
    /// Al menos un par válido fue nominado para todos los componentes necesarios
    Completed,
    /// No se pudo establecer ninguna ruta válida
    Failed,
}
