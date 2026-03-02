use crate::config::utils::{load_bool_or_default, load_u16_or_default, load_u32_or_default};

/// Resultado de analizar un paquete DCEP OPEN.
///
/// Determina si el canal de datos debe ser aceptado o rechazado
/// según la política configurada.
pub enum DcepDecision {
    /// El canal fue aceptado. Contiene los bytes del mensaje DCEP ACK
    /// listos para enviar al peer.
    Accept(Vec<u8>),
    /// El canal fue rechazado por no cumplir la política configurada.
    Reject,
}

/// Configuración de tipos y parámetros del protocolo DCEP.
///
/// Contiene los valores de los campos del protocolo usados para
/// construir y parsear mensajes DCEP OPEN y ACK.
pub struct DcepConfig {
    /// Tipo de mensaje DCEP OPEN (normalmente `0x03`).
    pub message_type_open: u8,

    /// Tipo de canal confiable y ordenado (`DATA_CHANNEL_RELIABLE`).
    pub data_channel_reliable: u8,
    /// Tipo de canal confiable y no ordenado (`DATA_CHANNEL_RELIABLE_UNORDERED`).
    pub data_channel_reliable_unordered: u8,
    /// Tipo de canal no confiable con retransmisiones limitadas (`DATA_CHANNEL_PARTIAL_RELIABLE_REXMIT`).
    pub data_channel_pr_rexmit: u8,
    /// Tipo de canal no confiable con retransmisiones limitadas y no ordenado (`DATA_CHANNEL_PARTIAL_RELIABLE_REXMIT_UNORDERED`).
    pub data_channel_pr_rexmit_unordered: u8,

    /// Prioridad por defecto para canales nuevos.
    pub priority: u16,
    /// Parámetro de confiabilidad por defecto (número de retransmisiones o tiempo límite).
    pub reliability_param: u32,
}

/// Representa un mensaje DCEP OPEN parseado.
///
/// Contiene los parámetros negociados por el peer para abrir
/// un nuevo canal de datos SCTP.
pub struct DcepOpen {
    /// Tipo de canal solicitado por el peer. Ver constantes en [`DcepConfig`].
    pub channel_type: u8,
    /// Prioridad del canal solicitada por el peer.
    pub priority: u16,
    /// Parámetro de confiabilidad solicitado por el peer.
    pub reliability_param: u32,
    /// Etiqueta del canal codificada en UTF-8.
    pub label: Vec<u8>,
    /// Protocolo de la aplicación codificado en UTF-8.
    pub protocol: Vec<u8>,
}

/// Política de aceptación de canales DCEP entrantes.
///
/// Define qué tipos de canal y parámetros se permiten. Se carga
/// desde la configuración en la sección `[sctp]`.
pub struct DcepPolicy {
    /// Permite canales confiables y ordenados (`DATA_CHANNEL_RELIABLE`).
    pub allow_reliable_ordered: bool,
    /// Permite canales confiables y no ordenados (`DATA_CHANNEL_RELIABLE_UNORDERED`).
    pub allow_reliable_unordered: bool,
    /// Permite canales no confiables y ordenados (`DATA_CHANNEL_PARTIAL_RELIABLE_*`).
    pub allow_unreliable_ordered: bool,
    /// Permite canales no confiables y no ordenados.
    pub allow_unreliable_unordered: bool,
    /// Prioridad máxima aceptada. Canales con prioridad superior serán rechazados.
    pub max_priority: u16,
    /// Parámetro de confiabilidad máximo aceptado.
    pub max_reliability_param: u32,
}

impl DcepPolicy {
    /// Carga la política desde la configuración en la sección `[sctp]`.
    ///
    /// Si alguna clave no está presente, se usan los valores por defecto:
    pub fn load() -> Self {
        Self {
            allow_reliable_ordered: load_bool_or_default("sctp", "allow_reliable_ordered", true),
            allow_reliable_unordered: load_bool_or_default(
                "sctp",
                "allow_reliable_unordered",
                true,
            ),
            allow_unreliable_ordered: load_bool_or_default(
                "sctp",
                "allow_unreliable_ordered",
                false,
            ),
            allow_unreliable_unordered: load_bool_or_default(
                "sctp",
                "allow_unreliable_unordered",
                false,
            ),
            max_priority: load_u16_or_default("sctp", "max_priority", 1024),
            max_reliability_param: load_u32_or_default("sctp", "max_reliability_param", 0),
        }
    }
}
