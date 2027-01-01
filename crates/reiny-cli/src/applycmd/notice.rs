//! What the user learns before a plan reaches a running owner.

use std::io::BufRead;
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};

use reiny_launch::PreparedDeployment;

use super::running::find_owner;
use crate::control::Control;

/// Say that every component host is about to restart. An owner that cannot be read is left
/// to the `apply` itself to report.
pub(super) fn full_restart(prepared: &PreparedDeployment, control: &Control) {
    let running = find_owner(&prepared.root, || control.check().is_err())
        .ok()
        .flatten()
        .and_then(|owner| owner.status().ok());
    if let Some(reason) =
        running.and_then(|running| reiny_launch::restarts_every_component_host(&running, prepared))
    {
        err!("apply restarts every component host: {reason}");
    }
}

/// How long a last notice may take to reach the log; below the wait of [`leftovers`].
const LATE: Duration = Duration::from_millis(80);

/// Forward only this owner's gate notices; a hung log read must not hold up `apply`.
pub(super) fn leftovers(root: &std::path::Path, offset: u64) -> Option<impl FnOnce()> {
    use std::io::Seek as _;
    let path = root.join(".reiny/owner.log");
    let (finish, wait) = channel::<()>();
    let (sent, done) = channel();
    std::thread::Builder::new()
        .spawn(move || -> std::io::Result<()> {
            let mut file = std::io::BufReader::new(std::fs::File::open(path)?);
            file.seek(std::io::SeekFrom::Start(offset))?;
            forward(file, &wait, |text| err!("{text}"))?;
            let _ = sent.send(());
            Ok(())
        })
        .ok()?;
    Some(move || {
        drop(finish);
        let _ = done.recv_timeout(Duration::from_millis(100));
    })
}

/// Say every gate notice in `log` until `wait` ends, and what is written up to then. The owner
/// writes its log on a thread of its own, so once there has been a notice, the last one may
/// come a moment later.
fn forward(
    mut log: impl BufRead,
    wait: &Receiver<()>,
    mut say: impl FnMut(&str),
) -> std::io::Result<()> {
    let mut line = String::new();
    let mut said = false;
    let mut ended: Option<Instant> = None;
    loop {
        if log.read_line(&mut line)? > 0 {
            if line.ends_with('\n') {
                if let Some((_, text)) = line.split_once("leftover cleanup: ") {
                    say(text.trim_end());
                    said = true;
                }
                line.clear();
            }
            continue;
        }
        match ended {
            None => {
                if wait.recv_timeout(Duration::from_millis(50)) != Err(RecvTimeoutError::Timeout) {
                    ended = Some(Instant::now());
                }
            }
            Some(at) if said && at.elapsed() < LATE => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Some(_) => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufReader, Read};

    use super::*;

    const ENDED: &[u8] = b"WARN leftover cleanup: driver ended after SIGTERM\n";

    /// A log that grows: every item is what one read finds, an empty one the end so far.
    struct Growing(std::vec::IntoIter<&'static [u8]>);

    impl Read for Growing {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            self.0.next().unwrap_or_default().read(buffer)
        }
    }

    fn said(log: Vec<&'static [u8]>) -> std::io::Result<Vec<String>> {
        let (finish, wait) = channel();
        drop(finish);
        let mut said = Vec::new();
        forward(BufReader::new(Growing(log.into_iter())), &wait, |text| {
            said.push(text.to_owned());
        })?;
        Ok(said)
    }

    #[test]
    fn a_notice_written_just_before_the_end_is_said() -> std::io::Result<()> {
        assert_eq!(said(vec![b"", ENDED])?, ["driver ended after SIGTERM"]);
        Ok(())
    }

    #[test]
    fn the_last_notice_may_come_a_moment_after_the_end() -> std::io::Result<()> {
        let log: Vec<&'static [u8]> =
            vec![b"leftover cleanup: still there\n", b"", b"", b"", ENDED];
        assert_eq!(said(log)?, ["still there", "driver ended after SIGTERM"]);
        Ok(())
    }
}
