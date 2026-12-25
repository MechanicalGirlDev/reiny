//! Which process a `@stop` is meant for. A request names a namespace, so one that was slow on
//! its way can reach a process that was started after the one it was sent for. A deployment owner
//! therefore gives each process [`SPAWNED_ENV`] and puts the same form into each request:
//! `<owner>:<nanoseconds>`, both from the owner's monotonic clock. A module reads no clock.

use crate::engine::{Key, RawQuery};

pub(super) const SPAWNED_ENV: &str = "REINY_SPAWNED";

/// No owner writes more.
const LIMIT: usize = 128;

fn parse(value: &[u8]) -> Option<(&str, u64)> {
    if value.len() > LIMIT {
        return None;
    }
    let (owner, time) = std::str::from_utf8(value).ok()?.rsplit_once(':')?;
    if owner.is_empty() || !time.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((owner, time.parse().ok()?))
}

/// Whether the owner that started this process sent `request` before it did. Anything missing,
/// unreadable or from another owner is no reason to go on running: times of two owners, two
/// machines or two boots say nothing about each other.
pub(super) fn is_for_an_earlier_process(spawned: Option<&str>, request: Option<&[u8]>) -> bool {
    let spawned = spawned.and_then(|value| parse(value.as_bytes()));
    let request = request.and_then(parse);
    matches!((spawned, request), (Some((mine, started)), Some((theirs, sent)))
        if mine == theirs && sent < started)
}

/// Answer the request and go on.
pub(super) fn ignore(thread: std::thread::Builder, query: Box<dyn RawQuery>, key: Key) {
    // Beside the engine's thread: a reply may block, and so may the log.
    let answer = thread.spawn(move || {
        // Before the log: a full pipe must not leave the owner without an answer.
        let answered = query.reply(&key, b"ack".to_vec(), None);
        tracing::info!("ignored a stop request that the owner sent before it started this process");
        if let Err(error) = answered {
            tracing::warn!(%key, %error, "stop acknowledgement failed");
        }
    });
    if let Err(error) = answer {
        tracing::warn!(%error, "stop acknowledgement failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_older_request_of_the_same_owner_is_ignored() {
        let ignored = |spawned: &str, request: &str| {
            is_for_an_earlier_process(Some(spawned), Some(request.as_bytes()))
        };
        assert!(ignored("a:100", "a:99"), "older, of the same owner");
        assert!(!ignored("a:100", "a:100"), "of the same time");
        assert!(!ignored("a:100", "a:101"), "of the running process");
        assert!(!ignored("a:100", "b:99"), "of another owner");
        let long = format!("{}:99", "a".repeat(LIMIT));
        assert!(!ignored(&long.replace(":99", ":100"), &long), "too long");
        for unreadable in [
            "",
            "99",
            ":99",
            "a:",
            "a:+99",
            "a:-1",
            "a:9x",
            "a:99999999999999999999",
        ] {
            assert!(!ignored("a:100", unreadable), "request {unreadable:?}");
            assert!(!ignored(unreadable, "a:1"), "value {unreadable:?}");
        }
        assert!(!is_for_an_earlier_process(None, Some(b"a:99")), "no value");
        assert!(
            !is_for_an_earlier_process(Some("a:100"), None),
            "no payload"
        );
        assert!(
            !is_for_an_earlier_process(Some("a:100"), Some(b"a:\xff")),
            "no text"
        );
    }
}
