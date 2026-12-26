//! Ctrl+C, SIGTERM and SIGHUP, for a command that has to end in order: it is told of the
//! signal, cleans up, and then ends as the signal asks for.

use anyhow::{Context, Result};

/// A signal by its number; `None` is Ctrl+C.
pub(crate) type Signal = Option<i32>;

/// Call `stop` for Ctrl+C and for each SIGTERM and SIGHUP. One of the two that whoever started
/// the command ignores stays ignored (`nohup`). Windows has Ctrl+C only.
pub(crate) fn on_stop(stop: impl Fn(Signal) + Clone + Send + 'static) -> Result<()> {
    // Whichever it is, nothing waits for an output without end from here on.
    let stop = move |signal| {
        crate::output::interrupt();
        stop(signal);
    };
    ctrlc::set_handler({
        let stop = stop.clone();
        move || stop(None)
    })
    .context("installing Ctrl+C handler")?;
    #[cfg(unix)]
    on_termination(stop)?;
    Ok(())
}

#[cfg(unix)]
fn on_termination(stop: impl Fn(Signal) + Clone + Send + 'static) -> Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    // Registered before returning, so that nothing is started without the handlers.
    let entered = runtime.enter();
    for kind in [SignalKind::terminate(), SignalKind::hangup()] {
        let number = kind.as_raw_value();
        if ignored(number).context("reading a signal disposition")? {
            continue;
        }
        let mut arrivals = signal(kind).context("installing the SIGTERM and SIGHUP handlers")?;
        let stop = stop.clone();
        runtime.spawn(async move {
            while arrivals.recv().await.is_some() {
                stop(Some(number));
            }
        });
    }
    drop(entered);
    std::thread::Builder::new()
        .name("reiny-signals".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))
        .context("starting the signal thread")?;
    Ok(())
}

/// Whether `signal` is ignored in this process.
#[cfg(unix)]
pub(crate) fn ignored(signal: libc::c_int) -> std::io::Result<bool> {
    // SAFETY: all-zero bytes are a valid `sigaction`.
    let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
    // SAFETY: the null new action changes nothing, and `current` is a live place
    // for the old one.
    if unsafe { libc::sigaction(signal, std::ptr::null(), &raw mut current) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(current.sa_sigaction == libc::SIG_IGN)
}

static NOTED: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

/// Keep for `main` by which signal the command that is returning has to end.
pub(crate) fn note_end(signal: Signal) {
    if let Some(signal) = signal {
        NOTED.store(signal, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) fn noted_end() -> Signal {
    Some(NOTED.load(std::sync::atomic::Ordering::Acquire)).filter(|signal| *signal != 0)
}

/// End this process by `signal`, so that whoever sent it sees that it was followed. The
/// kernel does not let PID 1 of a container end that way: it exits with 128 + the number.
pub(crate) fn end_by(signal: i32) -> std::process::ExitCode {
    #[cfg(unix)]
    // SAFETY: restoring the default action of a signal and raising it touch no memory.
    unsafe {
        libc::signal(signal, libc::SIG_DFL);
        libc::raise(signal);
    }
    std::process::ExitCode::from(u8::try_from(128 + signal).unwrap_or(1))
}
