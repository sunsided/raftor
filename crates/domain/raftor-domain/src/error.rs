//! What a grain call can fail with (ADR 0008).

mod wire;

use std::convert::Infallible;
use std::fmt;

/// The error of a grain call: the method's own error `E`, or a runtime failure.
///
/// Callers can always tell an application error ([`CallError::Application`]) from an
/// infrastructure error (every other variant). Methods without an error type use the default
/// `E = Infallible`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError<E = Infallible> {
    /// The method ran and returned `Err(E)`. This is an ordinary reply; it does not poison.
    Application(E),
    /// The call would wait on a turn that is itself waiting on this call (ADR 0005).
    Deadlock,
    /// The call's deadline passed before a reply arrived.
    Timeout,
    /// The caller cancelled the call.
    Cancelled,
    /// The grain's shard is moving or has no owner; retrying later may succeed.
    Unavailable,
    /// The target does not serve the interface version the call was made for.
    VersionMismatch,
    /// The turn panicked or its commit failed; the activation was discarded (ADR 0006).
    Poisoned,
    /// The grain failed to activate repeatedly and is refused until its back-off ends.
    Quarantined,
    /// The target refused the call because it is overloaded.
    Overloaded,
    /// The message could not be delivered; the text says why.
    Transport(String),
}

impl CallError<Infallible> {
    /// Turn an infrastructure-only error into the error of a method with error type `E`.
    #[must_use]
    pub fn widen<E>(self) -> CallError<E> {
        match self {
            Self::Application(never) => match never {},
            Self::Deadlock => CallError::Deadlock,
            Self::Timeout => CallError::Timeout,
            Self::Cancelled => CallError::Cancelled,
            Self::Unavailable => CallError::Unavailable,
            Self::VersionMismatch => CallError::VersionMismatch,
            Self::Poisoned => CallError::Poisoned,
            Self::Quarantined => CallError::Quarantined,
            Self::Overloaded => CallError::Overloaded,
            Self::Transport(reason) => CallError::Transport(reason),
        }
    }
}

impl<E> CallError<E> {
    /// The variant's name, such as `"Timeout"`: a bounded value for metric attributes,
    /// which neither the application error nor a transport reason may leak into.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Application(_) => "Application",
            Self::Deadlock => "Deadlock",
            Self::Timeout => "Timeout",
            Self::Cancelled => "Cancelled",
            Self::Unavailable => "Unavailable",
            Self::VersionMismatch => "VersionMismatch",
            Self::Poisoned => "Poisoned",
            Self::Quarantined => "Quarantined",
            Self::Overloaded => "Overloaded",
            Self::Transport(_) => "Transport",
        }
    }

    /// The application error, or `infrastructure` applied to any other failure.
    ///
    /// A grain that forwards a callee's error type uses this to map runtime failures into
    /// one of its own variants:
    /// `error.into_application(|other| MyError::Unavailable(other.to_string()))`.
    #[must_use]
    pub fn into_application(self, infrastructure: impl FnOnce(CallError) -> E) -> E {
        self.partition().unwrap_or_else(infrastructure)
    }

    /// The application error as `Ok`, or the infrastructure failure as `Err`.
    fn partition(self) -> Result<E, CallError> {
        Err(match self {
            Self::Application(error) => return Ok(error),
            Self::Deadlock => CallError::Deadlock,
            Self::Timeout => CallError::Timeout,
            Self::Cancelled => CallError::Cancelled,
            Self::Unavailable => CallError::Unavailable,
            Self::VersionMismatch => CallError::VersionMismatch,
            Self::Poisoned => CallError::Poisoned,
            Self::Quarantined => CallError::Quarantined,
            Self::Overloaded => CallError::Overloaded,
            Self::Transport(reason) => CallError::Transport(reason),
        })
    }
}

impl<E: fmt::Display> fmt::Display for CallError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Application(error) => write!(f, "{error}"),
            Self::Deadlock => f.write_str("call cycle into a busy activation"),
            Self::Timeout => f.write_str("call deadline passed"),
            Self::Cancelled => f.write_str("call cancelled"),
            Self::Unavailable => f.write_str("grain unavailable"),
            Self::VersionMismatch => f.write_str("interface version not served"),
            Self::Poisoned => f.write_str("activation poisoned"),
            Self::Quarantined => f.write_str("grain quarantined"),
            Self::Overloaded => f.write_str("target overloaded"),
            Self::Transport(reason) => write!(f, "transport: {reason}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for CallError<E> {}

#[cfg(test)]
mod tests {
    //! Conversion of call errors into the method's own error.

    use super::*;

    /// The application error passes through; every other failure goes through the closure.
    #[test]
    fn into_application_maps_only_infrastructure_errors() {
        let describe = |other: CallError| other.to_string();

        assert_eq!(
            CallError::Application("bad input".to_owned()).into_application(describe),
            "bad input"
        );
        assert_eq!(
            CallError::<String>::Timeout.into_application(describe),
            "call deadline passed"
        );
        assert_eq!(
            CallError::<String>::Transport("reset".to_owned()).into_application(describe),
            "transport: reset"
        );
    }
}
