// errors.rs

use crate::ice::channel::IceMessage;
use std::error::Error;
use std::fmt;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::mpsc;

/// Enum de errores del módulo ICE
#[derive(Debug)]
pub enum IceError {
    /// Failed to gather candidates (host, STUN, TURN)
    GatheringFailed {
        source: Option<String>, // detalle opcional del motivo
    },
    /// Error sending or receiving candidates through signaling
    SignalingFailed {
        reason: String, // descripción detallada
    },
    /// Failed connectivity check for a candidate pair
    ConnectivityCheckFailed {
        local_candidate: String,
        remote_candidate: String,
        reason: Option<String>,
    },
    /// Failed to nominate a valid candidate pair
    NominationFailed {
        candidate_pair: String,
        reason: Option<String>,
    },
    /// Timeout occurred waiting for responses or connectivity checks
    Timeout {
        duration_secs: u64,
        context: Option<String>,
    },
    /// Received an invalid or malformed candidate
    InvalidCandidate {
        candidate: String,
        reason: Option<String>,
    },
    /// Agent is in an unexpected or invalid state
    UnknownState {
        state: String,
        context: Option<String>,
    },
    /// Failed to send a message through IceChannel
    ChannelSendFailed {
        reason: String,
    },
    /// Failed to receive a message from IceChannel (blocking)
    ChannelReceiveFailed {
        reason: String,
    },
    /// Failed to receive a message from IceChannel (non-blocking)
    TryReceiveFailed {
        reason: String,
    },
    InvalidFormat {
        context: String,
    },
    InvalidComponentIndex(u8),

    ParseError(String),
}

impl fmt::Display for IceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IceError::GatheringFailed { source } => {
                write!(f, "Failed to gather candidates")?;
                if let Some(s) = source {
                    write!(f, ": {}", s)?;
                }
                Ok(())
            }
            IceError::SignalingFailed { reason } => {
                write!(f, "Signaling error: {}", reason)
            }
            IceError::ConnectivityCheckFailed {
                local_candidate,
                remote_candidate,
                reason,
            } => {
                write!(
                    f,
                    "Connectivity check failed between {} and {}",
                    local_candidate, remote_candidate
                )?;
                if let Some(r) = reason {
                    write!(f, ": {}", r)?;
                }
                Ok(())
            }
            IceError::NominationFailed {
                candidate_pair,
                reason,
            } => {
                write!(f, "Nomination failed for candidate pair {}", candidate_pair)?;
                if let Some(r) = reason {
                    write!(f, ": {}", r)?;
                }
                Ok(())
            }
            IceError::Timeout {
                duration_secs,
                context,
            } => {
                write!(f, "Timeout after {} seconds", duration_secs)?;
                if let Some(c) = context {
                    write!(f, ": {}", c)?;
                }
                Ok(())
            }
            IceError::InvalidCandidate { candidate, reason } => {
                write!(f, "Invalid candidate {}", candidate)?;
                if let Some(r) = reason {
                    write!(f, ": {}", r)?;
                }
                Ok(())
            }
            IceError::UnknownState { state, context } => {
                write!(f, "Unknown or invalid agent state: {}", state)?;
                if let Some(c) = context {
                    write!(f, ": {}", c)?;
                }
                Ok(())
            }
            IceError::ParseError(e) => write!(f, "ParseError: {}", e),
            IceError::InvalidComponentIndex(idx) => write!(f, "Invalid Component: {}", idx),
            IceError::InvalidFormat { context } => write!(f, "Invalid Format: {}", context),
            IceError::ChannelSendFailed { reason } => write!(f, "Channel send failed: {}", reason),
            IceError::ChannelReceiveFailed { reason } => {
                write!(f, "Channel receive failed: {}", reason)
            }
            IceError::TryReceiveFailed { reason } => write!(f, "Try receive failed: {}", reason),
        }
    }
}

impl Error for IceError {}

// Implementaciones From a nivel de módulo, no anidadas
impl From<std::io::Error> for IceError {
    fn from(err: std::io::Error) -> IceError {
        IceError::GatheringFailed {
            source: Some(err.to_string()),
        }
    }
}

impl From<mpsc::SendError<IceMessage>> for IceError {
    fn from(err: mpsc::SendError<IceMessage>) -> IceError {
        IceError::ChannelSendFailed {
            reason: err.to_string(),
        }
    }
}

impl From<mpsc::RecvError> for IceError {
    fn from(err: mpsc::RecvError) -> IceError {
        IceError::ChannelReceiveFailed {
            reason: err.to_string(),
        }
    }
}

impl From<mpsc::TryRecvError> for IceError {
    fn from(err: mpsc::TryRecvError) -> IceError {
        IceError::TryReceiveFailed {
            reason: err.to_string(),
        }
    }
}

impl<T> From<PoisonError<MutexGuard<'_, T>>> for IceError {
    fn from(err: PoisonError<MutexGuard<'_, T>>) -> Self {
        IceError::UnknownState {
            state: "Mutex poisoned".to_string(),
            context: Some(err.to_string()),
        }
    }
}

impl From<std::net::AddrParseError> for IceError {
    fn from(err: std::net::AddrParseError) -> IceError {
        IceError::ParseError(err.to_string())
    }
}
