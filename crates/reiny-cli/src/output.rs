//! What the CLI prints. An output that cannot be written, a reader that has gone or a full
//! disk, never changes what happens to a deployment and never the exit code of the thing
//! itself; `println!` and `eprintln!` panic there.

use std::io::{ErrorKind, Write as _};

use anyhow::{Context, Result};

/// A line for standard output that may be lost.
macro_rules! out {
    () => {
        crate::output::line(std::io::stdout(), format_args!(""))
    };
    ($($arg:tt)*) => {
        crate::output::line(std::io::stdout(), format_args!($($arg)*))
    };
}

/// A line of the result of a command: a reader that has gone leaves the command as it is, and
/// any other failure to write is its failure.
macro_rules! result {
    () => {
        crate::output::follow(format_args!(""))?
    };
    ($($arg:tt)*) => {
        crate::output::follow(format_args!($($arg)*))?
    };
}

/// A line for standard error that may be lost.
macro_rules! err {
    ($($arg:tt)*) => {
        crate::output::line(std::io::stderr(), format_args!($($arg)*))
    };
}

pub(crate) fn line(mut to: impl std::io::Write, line: std::fmt::Arguments<'_>) {
    let _ = writeln!(to, "{line}");
}

/// Print `text` as part of what a command was run for, and flush it so that a full disk is
/// seen. `false` once nobody reads standard output any more, which ends a command that goes on
/// printing, quietly, as in `reiny topic echo | head`.
pub(crate) fn follow(text: std::fmt::Arguments<'_>) -> Result<bool> {
    let mut stdout = std::io::stdout().lock();
    match writeln!(stdout, "{text}").and_then(|()| stdout.flush()) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(error).context("writing to standard output"),
    }
}
