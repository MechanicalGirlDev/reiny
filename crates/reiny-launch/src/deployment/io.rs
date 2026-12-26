use std::fs::TryLockError;
use std::time::Duration;

use super::{
    Connection, Context, Control, DeploymentStatus, ErrorKind, FileLock, IO_TIMEOUT, Instant,
    MAX_FRAME, OpenOptions, Path, Read, Request, Response, Result, Serialize, TcpStream, Write,
    bail, digest, ensure,
};

pub(super) fn private_directory(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

pub(super) fn lock_file(path: &Path) -> Result<FileLock> {
    let open = || {
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)
    };
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match FileLock::new(open()?) {
            Ok(lock) => return Ok(lock),
            // `root_is_owned` holds the lock shared for a moment: wait that out. An owner
            // holds it exclusively and is refused at once.
            Err(TryLockError::WouldBlock) if Instant::now() < deadline && no_owner(&open()?)? => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("deployment already has an owner ({})", path.display())
                });
            }
        }
    }
}

/// Whether nobody holds `file` exclusively.
fn no_owner(file: &std::fs::File) -> Result<bool> {
    match file.try_lock_shared() {
        Ok(()) => {
            file.unlock()?;
            Ok(true)
        }
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(super) fn nonce() -> Result<String> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("generating owner credential: {error}"))?;
    Ok(digest(&bytes))
}

pub(super) fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    write_json(path, value, true)
}

/// `atomic_json` without the `fsync`, for a file that nothing reads after a crash. The owner's
/// loop writes such files when it starts processes, and must not wait for the disk there.
pub(super) fn replace_json(path: &Path, value: &impl Serialize) -> Result<()> {
    write_json(path, value, false)
}

fn write_json(path: &Path, value: &impl Serialize, synced: bool) -> Result<()> {
    let parent = path.parent().context("state path has no parent")?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(temporary.as_file_mut(), value)?;
    if synced {
        #[cfg(test)]
        held::wait(path)?;
        temporary.as_file().sync_all()?;
    }
    temporary
        .persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("persisting {}", path.display()))?;
    Ok(())
}

pub(super) fn write_frame(stream: &mut TcpStream, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= MAX_FRAME, "owner frame exceeds size limit");
    stream.write_all(&u32::try_from(bytes.len())?.to_be_bytes())?;
    stream.write_all(&bytes)?;
    Ok(())
}

pub(super) fn read_frame<T: serde::de::DeserializeOwned>(stream: &mut TcpStream) -> Result<T> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length)?;
    let length = usize::try_from(u32::from_be_bytes(length))?;
    ensure!(length <= MAX_FRAME, "owner frame exceeds size limit");
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub(super) fn receive(connection: &mut Connection) -> Result<Option<Request>> {
    ensure!(
        Instant::now() < connection.deadline,
        "owner request timed out"
    );
    let mut buffer = [0_u8; 8192];
    loop {
        match connection.stream.read(&mut buffer) {
            Ok(0) => bail!("client disconnected"),
            Ok(count) => {
                connection.bytes.extend_from_slice(&buffer[..count]);
                ensure!(
                    connection.bytes.len() <= MAX_FRAME + 4,
                    "owner frame exceeds size limit"
                );
                if let Some(prefix) = connection.bytes.get(..4) {
                    let length = usize::try_from(u32::from_be_bytes(prefix.try_into()?))?;
                    ensure!(length <= MAX_FRAME, "owner frame exceeds size limit");
                    if connection.bytes.len() >= length + 4 {
                        return Ok(Some(serde_json::from_slice(
                            &connection.bytes[4..length + 4],
                        )?));
                    }
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error.into()),
        }
    }
}

pub(super) fn authenticated(control: &Control, request: &Request) -> bool {
    let difference = control
        .token
        .bytes()
        .zip(request.token.bytes())
        .fold(0_u8, |difference, (left, right)| {
            difference | (left ^ right)
        });
    control.token.len() == request.token.len()
        && difference == 0
        && control.owner_generation == request.owner_generation
}

/// Whether the client of a registered waiter has gone. It sends nothing after its
/// request, so only an open connection has no data and no end yet.
pub(super) fn disconnected(stream: &TcpStream) -> bool {
    // The acknowledgement of a subscription left the shared socket blocking.
    if stream.set_nonblocking(true).is_err() {
        return true;
    }
    match stream.peek(&mut [0]) {
        Ok(count) => count == 0,
        Err(error) => !matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted),
    }
}

pub(super) fn reply(mut stream: TcpStream, result: Result<DeploymentStatus>) {
    let response = match result {
        Ok(status) => Response {
            status: Some(status),
            error: None,
        },
        Err(error) => Response {
            status: None,
            error: Some(format!("{error:#}")),
        },
    };
    let result = (|| {
        stream.set_nonblocking(false)?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        write_frame(&mut stream, &response)
    })();
    if let Err(error) = result {
        tracing::debug!(%error, "owner client disconnected before response");
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::lock_file;

    /// `root_is_owned` holds the lock shared for a moment. An owner that starts then must
    /// not take that for another owner; another owner is still refused at once.
    #[test]
    fn a_reader_does_not_keep_an_owner_out_and_an_owner_does() -> anyhow::Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        let reader = file.reopen()?;
        reader.try_lock_shared()?;
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            reader.unlock()
        });
        let lock = lock_file(file.path())?;
        release
            .join()
            .map_err(|_| anyhow::anyhow!("reader panicked"))??;

        let asked = Instant::now();
        assert!(lock_file(file.path()).is_err());
        assert!(asked.elapsed() < Duration::from_millis(500));
        drop(lock);
        Ok(())
    }
}

/// The `fsync` of a file below a held directory does not return, as on a disk that does
/// not answer; below a refused one it fails, as on a full disk.
#[cfg(test)]
pub(super) mod held {
    use std::path::{Path, PathBuf};
    use std::sync::{Condvar, Mutex, PoisonError};

    static HELD: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    static RELEASED: Condvar = Condvar::new();
    static REFUSED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(in crate::deployment) struct Refusal(PathBuf);

    impl Drop for Refusal {
        fn drop(&mut self) {
            let mut refused = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
            refused.retain(|directory| directory != &self.0);
        }
    }

    pub(in crate::deployment) fn refuse(directory: &Path) -> Refusal {
        let mut refused = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
        refused.push(directory.to_owned());
        Refusal(directory.to_owned())
    }

    pub(in crate::deployment) struct Hold(PathBuf);

    impl Drop for Hold {
        fn drop(&mut self) {
            let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
            held.retain(|directory| directory != &self.0);
            RELEASED.notify_all();
        }
    }

    pub(in crate::deployment) fn hold(directory: &Path) -> Hold {
        let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
        held.push(directory.to_owned());
        Hold(directory.to_owned())
    }

    pub(in crate::deployment) fn wait(path: &Path) -> std::io::Result<()> {
        let refused = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
        if refused.iter().any(|directory| path.starts_with(directory)) {
            return Err(std::io::ErrorKind::StorageFull.into());
        }
        drop(refused);
        let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
        while held.iter().any(|directory| path.starts_with(directory)) {
            held = RELEASED.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        Ok(())
    }
}
