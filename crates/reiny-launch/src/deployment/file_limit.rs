//! The soft limit of open files. The owner holds descriptors for every connection of every
//! session, one session for each module, so that the usual 1024 are too few for 16 modules.
//! It raises its own soft limit; what it starts keeps the one it would have had.

use std::io;
use std::os::unix::process::CommandExt as _;
use std::process::Command;
use std::sync::OnceLock;

/// The owner asks for no more: not for the whole hard limit, which a container may set to a
/// thousand million. macOS refuses more than `OPEN_MAX`.
const WANTED: libc::rlim_t = if cfg!(target_os = "macos") {
    10_240
} else {
    65_536
};

/// The soft limit this process had before it raised it.
static BEFORE: OnceLock<libc::rlim_t> = OnceLock::new();

/// Raise the soft limit of this process. Where that is refused, it goes on with what it has.
pub(super) fn raise() {
    if BEFORE.get().is_some() {
        return;
    }
    match get().and_then(|limit| raise_from(limit, set)) {
        Ok(Some(before)) => {
            // Another owner in this process that got here first has the same value.
            BEFORE.get_or_init(|| before);
        }
        Ok(None) => {}
        Err(error) => tracing::warn!("the limit of open files stays as it is: {error}"),
    }
}

/// Have the program of `command` start with the soft limit this process had. To be the last
/// thing added to `command`: what runs before it may need a descriptor above that limit.
pub(super) fn keep_for(command: &mut Command) {
    let Some(&before) = BEFORE.get() else {
        return;
    };
    // SAFETY: `getrlimit` and `setrlimit` are system calls that allocate nothing and take
    // no lock, and the error of either is made without allocating.
    unsafe {
        command.pre_exec(move || {
            let limit = get()?;
            set(&libc::rlimit {
                rlim_cur: before.min(limit.rlim_max),
                ..limit
            })
        });
    }
}

/// Raise the soft limit of `limit` through `set`, and give the one it was if it was raised.
/// The hard limit stays.
fn raise_from(
    limit: libc::rlimit,
    set: impl FnOnce(&libc::rlimit) -> io::Result<()>,
) -> io::Result<Option<libc::rlim_t>> {
    // `RLIM_INFINITY` is the largest value, so that it needs no case of its own.
    let wanted = WANTED.min(limit.rlim_max);
    if limit.rlim_cur >= wanted {
        return Ok(None);
    }
    set(&libc::rlimit {
        rlim_cur: wanted,
        ..limit
    })?;
    Ok(Some(limit.rlim_cur))
}

fn get() -> io::Result<libc::rlimit> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the kernel writes one `rlimit` where it is told to.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(limit)
}

fn set(limit: &libc::rlimit) -> io::Result<()> {
    // SAFETY: the kernel reads one `rlimit` from where it is told to.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is set, and what is given back as the limit of before.
    fn raised(soft: libc::rlim_t, hard: libc::rlim_t) -> (Option<[libc::rlim_t; 2]>, bool) {
        let mut asked = None;
        let before = raise_from(
            libc::rlimit {
                rlim_cur: soft,
                rlim_max: hard,
            },
            |limit| {
                asked = Some([limit.rlim_cur, limit.rlim_max]);
                Ok(())
            },
        );
        (asked, matches!(before, Ok(Some(before)) if before == soft))
    }

    #[test]
    fn the_soft_limit_is_raised_and_the_hard_one_stays() {
        assert_eq!(raised(1024, 524_288), (Some([WANTED, 524_288]), true));
        assert_eq!(raised(64, 4096), (Some([4096, 4096]), true));
        let infinite = libc::RLIM_INFINITY;
        assert_eq!(raised(1024, infinite), (Some([WANTED, infinite]), true));
    }

    #[test]
    fn a_limit_that_is_high_enough_is_left_alone() {
        for (soft, hard) in [
            (WANTED, 524_288),
            (WANTED + 1, 524_288),
            (libc::RLIM_INFINITY, libc::RLIM_INFINITY),
            (1024, 1024),
        ] {
            assert_eq!(raised(soft, hard), (None, false), "{soft} of {hard}");
        }
    }

    #[test]
    fn a_refusal_leaves_nothing_to_give_back() {
        let refused = raise_from(
            libc::rlimit {
                rlim_cur: 1024,
                rlim_max: 4096,
            },
            |_| Err(io::Error::from_raw_os_error(libc::EPERM)),
        );
        assert_eq!(
            refused.err().and_then(|error| error.raw_os_error()),
            Some(libc::EPERM)
        );
    }
}
