//! What the user learns before a plan reaches a running owner.

use std::io::BufRead;
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::Duration;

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

/// Say every gate notice in `log` until `wait` ends, and what was written up to then.
fn forward(
    mut log: impl BufRead,
    wait: &Receiver<()>,
    mut say: impl FnMut(&str),
) -> std::io::Result<()> {
    let mut line = String::new();
    let mut ending = false;
    loop {
        if log.read_line(&mut line)? > 0 {
            if line.ends_with('\n') {
                if let Some((_, text)) = line.split_once("leftover cleanup: ") {
                    say(text.trim_end());
                }
                line.clear();
            }
        } else if ending {
            return Ok(());
        } else {
            ending = wait.recv_timeout(Duration::from_millis(50)) != Err(RecvTimeoutError::Timeout);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufReader, Read};

    use super::*;

    /// A log whose text is written just after its end has been read.
    struct Late(Option<&'static [u8]>, bool);

    impl Read for Late {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if !std::mem::replace(&mut self.1, true) {
                return Ok(0);
            }
            self.0.take().unwrap_or_default().read(buffer)
        }
    }

    #[test]
    fn a_notice_written_just_before_the_end_is_said() -> std::io::Result<()> {
        let (finish, wait) = channel();
        drop(finish);
        let log = Late(
            Some(b"WARN leftover cleanup: driver ended after SIGTERM\n"),
            false,
        );
        let mut said = Vec::new();
        forward(BufReader::new(log), &wait, |text| {
            said.push(text.to_owned());
        })?;
        assert_eq!(said, ["driver ended after SIGTERM"]);
        Ok(())
    }
}
