use std::fmt;

use crate::BoxError;

/// Why a reload changed nothing.
#[derive(Debug)]
pub enum ReloadError {
    /// The configuration could not be read or parsed; no component ran.
    Load(BoxError),
    /// These components refused their new settings. Every component ran to
    /// the end, so this lists all of them, in registration order.
    Parts(Vec<PartError>),
}

/// One component's refusal.
#[derive(Debug)]
pub struct PartError {
    /// The name the component was registered under.
    pub part: &'static str,
    pub error: BoxError,
}

impl ReloadError {
    /// The names of the components that refused, empty for a
    /// [`Load`](Self::Load) error.
    pub fn failed_parts(&self) -> Vec<&'static str> {
        match self {
            ReloadError::Load(_) => Vec::new(),
            ReloadError::Parts(parts) => parts.iter().map(|p| p.part).collect(),
        }
    }
}

impl fmt::Display for ReloadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReloadError::Load(e) => write!(f, "cannot load the configuration: {e}"),
            ReloadError::Parts(parts) => {
                write!(f, "refused by ")?;
                for (i, p) in parts.iter().enumerate() {
                    if i > 0 {
                        write!(f, "; ")?;
                    }
                    write!(f, "{}: {}", p.part, p.error)?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ReloadError {}
