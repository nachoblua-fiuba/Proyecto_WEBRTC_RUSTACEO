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

    Succeeded,
}
