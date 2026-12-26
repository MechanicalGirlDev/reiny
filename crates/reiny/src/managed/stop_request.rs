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
        // Not here: this is the engine's thread, and the log may block.
        crate::deferred_log::write(move || tracing::warn!(%error, "stop acknowledgement failed"));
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

    /// A request that says when it was answered.
    struct Answered(Key, std::sync::mpsc::Sender<()>);

    impl RawQuery for Answered {
        fn key(&self) -> &Key {
            &self.0
        }

        fn payload(&self) -> Option<&[u8]> {
            None
        }

        fn attachment(&self) -> Option<&[u8]> {
            None
        }

        fn reply(self: Box<Self>, _: &Key, _: Vec<u8>, _: Option<Vec<u8>>) -> crate::Result<()> {
            let _ = self.1.send(());
            Ok(())
        }

        fn reply_err(self: Box<Self>, _: Vec<u8>) -> crate::Result<()> {
            Ok(())
        }
    }

    /// A `stderr` that takes nothing: a full pipe.
    struct Stuck;

    impl std::io::Write for Stuck {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            loop {
                std::thread::park();
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Run `test`, named `name`, in a process of its own whose log takes nothing.
    #[expect(clippy::expect_used, reason = "the set-up of the test")]
    fn with_a_stuck_log(name: &str, test: impl FnOnce()) {
        const CHILD: &str = "REINY_TEST_STUCK_LOG";
        // The log is the process's own, so this runs in one of its own.
        if std::env::var_os(CHILD).is_none() {
            let child = std::process::Command::new(std::env::current_exe().expect("this test"))
                .args([name, "--exact"])
                .env(CHILD, "1")
                .output()
                .expect("run");
            let said = String::from_utf8_lossy(&child.stdout);
            assert!(
                child.status.success() && said.contains("1 passed"),
                "{child:?}"
            );
            return;
        }
        let log = tracing_subscriber::fmt().with_writer(|| Stuck).finish();
        tracing::subscriber::set_global_default(log).expect("no log yet");
        test();
    }

    /// Ignore a request with `thread`; what it sends is the answer.
    fn ignored(thread: std::thread::Builder) -> std::sync::mpsc::Receiver<()> {
        let (answered, answer) = std::sync::mpsc::channel();
        let key = Key::module("domain", Some("module"), "@stop");
        let query = Box::new(Answered(key.clone(), answered));
        ignore(thread, query, key);
        answer
    }

    const PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);

    #[test]
    #[expect(clippy::expect_used, reason = "the set-up of the test")]
    fn an_old_request_is_answered_while_the_log_hangs() {
        let name = "managed::stop_request::tests::an_old_request_is_answered_while_the_log_hangs";
        with_a_stuck_log(name, || {
            ignored(std::thread::Builder::new())
                .recv_timeout(PATIENCE)
                .expect("no answer while the log hangs");
        });
    }

    #[test]
    #[expect(clippy::expect_used, reason = "the set-up of the test")]
    fn a_thread_that_cannot_be_started_does_not_log_on_the_engines_thread() {
        let name = "managed::stop_request::tests::\
                    a_thread_that_cannot_be_started_does_not_log_on_the_engines_thread";
        with_a_stuck_log(name, || {
            let (returned, back) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                // No system has a stack this large to give.
                let _answer = ignored(std::thread::Builder::new().stack_size(usize::MAX / 4));
                let _ = returned.send(());
            });
            back.recv_timeout(PATIENCE).expect("held by the log");
        });
    }
}
