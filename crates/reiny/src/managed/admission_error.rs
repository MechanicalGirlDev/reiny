use std::fmt;

#[derive(Debug)]
pub(crate) enum AdmissionError {
    InvalidIdentity(String),
    InvalidBindings(String),
    UnsupportedHostedBindings,
    MissingBindings,
    ShuttingDown,
    AlreadyPrepared,
    AlreadyReady,
    PortUnavailable { input: bool, name: String },
    NoLiveliness,
    ForeignTicket,
    StaleTicket,
    Transport(String),
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity(detail) => write!(f, "invalid hosted identity: {detail}"),
            Self::InvalidBindings(detail) => write!(f, "invalid hosted bindings: {detail}"),
            Self::UnsupportedHostedBindings => {
                f.write_str("hosted children and executables are unsupported")
            }
            Self::MissingBindings => f.write_str("module bindings are required"),
            Self::ShuttingDown => f.write_str("module is shutting down"),
            Self::AlreadyPrepared => f.write_str("module admission is already prepared"),
            Self::AlreadyReady => f.write_str("module is already ready"),
            Self::PortUnavailable { input, name } => write!(
                f,
                "declared {} port '{name}' has no live handle",
                if *input { "input" } else { "output" }
            ),
            Self::NoLiveliness => f.write_str("admission requires liveliness"),
            Self::ForeignTicket => f.write_str("admission ticket belongs to another context"),
            Self::StaleTicket => f.write_str("admission ticket is no longer current"),
            Self::Transport(detail) => write!(f, "admission transport: {detail}"),
        }
    }
}

impl std::error::Error for AdmissionError {}
