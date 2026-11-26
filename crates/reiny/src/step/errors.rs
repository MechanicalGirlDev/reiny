use std::fmt;

use super::{StepInput, StepType};

/// A request rejected before dispatching any node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepRequestError {
    /// Logical duration must be positive.
    ZeroDt,
    /// Logical end time cannot be represented.
    TimeOverflow,
    /// The next tick index cannot be represented.
    TickOverflow,
    /// A required external value is absent.
    MissingInput(StepInput),
    /// A supplied value has no external route.
    UnexpectedInput(StepInput),
    /// An external value has a different exact schema.
    TypeMismatch {
        /// External input address.
        input: StepInput,
        /// Declared schema.
        expected: StepType,
        /// Supplied schema.
        actual: StepType,
    },
}

impl fmt::Display for StepRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid step request: {self:?}")
    }
}

impl std::error::Error for StepRequestError {}
