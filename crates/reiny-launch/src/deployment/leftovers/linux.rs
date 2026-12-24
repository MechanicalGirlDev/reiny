//! What an owner that died left running: found by the records it and its processes wrote, told
//! apart from strangers, stopped where that is certain and reported where it is not. A signal
//! goes only to a process that has a record with its boot, pid and start time.
//! See `docs/design/owner-gone.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::TryLockError;

use std::io::{ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

use reiny_core::owner_record::{
    OwnerRecord, ProcessStat, RECORD_VERSION, TOKEN_ENV, boot_id, check_private_directory, own_uid,
};

use super::super::{
    Duration, Instant, OpenOptions, Path, PathBuf, STOP_GRACE, lock_file, private_directory,
};
use super::{Leftovers, shared_directory};

/// How long a process may take to vanish after `SIGKILL`.
const KILL_WAIT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);

/// A process some record names, with what its records say; `None` when they are damaged.
struct Recorded {
    record: Option<OwnerRecord>,
    path: PathBuf,
}

/// Everything the record directories of dead owners hold, by pid and start time.
#[derive(Default)]
struct Records {
    processes: BTreeMap<(u32, u64), Recorded>,
    tokens: BTreeSet<String>,
    groups: BTreeSet<u32>,
    files: Vec<PathBuf>,
    directories: Vec<PathBuf>,
}

/// A recorded process that is certainly ours, held so that its pid cannot name another one.
struct Proven {
    pid: u32,
    handle: OwnedFd,
    what: String,
}

/// The directory of one owner per token below `identity`, the records of one deployment.
pub(super) fn owners_below(identity: &Path, leftovers: &mut Leftovers) -> Vec<PathBuf> {
    let listed = identity
        .parent()
        .map_or(Ok(()), check_private_directory)
        .and_then(|()| check_private_directory(identity))
        .and_then(|()| std::fs::read_dir(identity));
    match listed {
        Ok(entries) => entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect(),
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => {
            leftovers.undecided.push(distrusted(identity, &error));
            Vec::new()
        }
    }
}

fn distrusted(path: &Path, error: &dyn std::fmt::Display) -> String {
    let path = path.display();
    format!(
        "the records in {path} cannot be read or trusted ({error}), so left processes cannot be \
         told apart. Look at it with `ls -ld {path}` and `ls -l {path}`; once no process of this \
         deployment is left, remove it and run the command again."
    )
}

/// Stop what the owners of `directories` left behind. With `search`, also look for processes
/// that carry such an owner's token without a record; a live owner that is ending has none to
/// look for.
pub(super) fn sweep(directories: &[PathBuf], search: bool, leftovers: &mut Leftovers) {
    let records = read(directories, leftovers);
    let boot = match boot_id() {
        Ok(boot) => boot,
        Err(error) => {
            leftovers
                .undecided
                .push(format!("cannot look for left processes: {error}"));
            return;
        }
    };
    let found: Vec<_> = records
        .processes
        .iter()
        .filter(|(key, recorded)| runs(**key, recorded, &boot))
        .collect();
    // Modules that the pipe reached are ending by themselves: let them finish.
    within(STOP_GRACE, || {
        !found
            .iter()
            .any(|(key, recorded)| runs(**key, recorded, &boot))
    });
    let mut proven = Vec::new();
    let mut settled = BTreeSet::new();
    for (key, recorded) in found {
        let ended = || {
            let module = module_of(recorded);
            format!(
                "left process pid {} (module {module}) ended by itself",
                key.0
            )
        };
        if !runs(*key, recorded, &boot) {
            leftovers.ended.push(ended());
            continue;
        }
        settled.insert(key.0);
        let Some(record) = &recorded.record else {
            leftovers.undecided.push(unsure(
                key.0,
                "?",
                &format!("its record {} is damaged", recorded.path.display()),
            ));
            continue;
        };
        match prove(record) {
            Ok(Some(process)) => proven.push(process),
            Ok(None) => leftovers.ended.push(ended()),
            Err(reason) => leftovers
                .undecided
                .push(unsure(record.pid, &record.module, &reason)),
        }
    }
    stop(proven, leftovers);
    if search && !records.tokens.is_empty() {
        let mut found = Vec::new();
        within(STOP_GRACE, || {
            found = strays(&records, &settled);
            found.is_empty()
        });
        leftovers.undecided.extend(found);
    }
    if leftovers.undecided.is_empty() {
        remove(&records);
    }
}

/// Whether the very process of a record still runs.
fn runs(key: (u32, u64), recorded: &Recorded, boot: &str) -> bool {
    alive(key.0, key.1)
        && key.0 != std::process::id()
        && recorded
            .record
            .as_ref()
            .is_none_or(|record| record.boot_id == boot)
}

fn module_of(recorded: &Recorded) -> &str {
    recorded
        .record
        .as_ref()
        .map_or("?", |record| record.module.as_str())
}

/// Name what still runs of `directories` without touching it: an owner of their deployment
/// holds its lock, so they may be that owner's.
fn name_only(directories: &[PathBuf], leftovers: &mut Leftovers) {
    let records = read(directories, leftovers);
    let boot = match boot_id() {
        Ok(boot) => boot,
        Err(error) => {
            leftovers
                .undecided
                .push(format!("cannot look for left processes: {error}"));
            return;
        }
    };
    for (key, recorded) in &records.processes {
        if runs(*key, recorded, &boot) {
            leftovers.undecided.push(format!(
                "pid {} (module {}) was not touched: an owner of this deployment is running, or \
                 another command is at work on it. Stop it where it runs, then run this command \
                 again.",
                key.0,
                module_of(recorded)
            ));
        }
    }
}

fn read(directories: &[PathBuf], leftovers: &mut Leftovers) -> Records {
    let mut records = Records::default();
    for directory in directories {
        let entries =
            check_private_directory(directory).and_then(|()| std::fs::read_dir(directory));
        let entries = match entries {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => {
                leftovers.undecided.push(distrusted(directory, &error));
                continue;
            }
        };
        let token = directory
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        records.tokens.insert(token.clone());
        records.directories.push(directory.clone());
        for path in entries.filter_map(Result::ok).map(|entry| entry.path()) {
            let Some((key, partial)) = named_process(&path) else {
                leftovers.undecided.push(distrusted(&path, &"not a record"));
                continue;
            };
            records.files.push(path.clone());
            let record = if partial {
                None
            } else {
                read_record(&path).filter(|record| {
                    (record.pid, record.start_time) == key && record.token == token
                })
            };
            if let Some(record) = &record {
                records.groups.insert(record.process_group);
            }
            let known = records
                .processes
                .entry(key)
                .or_insert(Recorded { record: None, path });
            // One whole copy is enough, whichever directory it is in.
            if known.record.is_none() {
                known.record = record;
            }
        }
    }
    records
}

/// The pid and start time a record file is named after, and whether it is still being written.
fn named_process(path: &Path) -> Option<((u32, u64), bool)> {
    let name = path.file_name()?.to_str()?;
    let (stem, partial) = match name.strip_suffix(".json") {
        Some(stem) => (stem, false),
        None => (name.strip_suffix(".tmp")?.rsplit_once('.')?.0, true),
    };
    let (pid, start_time) = stem.split_once('-')?;
    Some(((pid.parse().ok()?, start_time.parse().ok()?), partial))
}

/// A record only counts if this user wrote it and nobody else could have.
fn read_record(path: &Path) -> Option<OwnerRecord> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let found = file.metadata().ok()?;
    if !found.is_file() || found.uid() != own_uid().ok()? || found.mode() & 0o022 != 0 {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(4096).read_to_end(&mut bytes).ok()?;
    serde_json::from_slice::<OwnerRecord>(&bytes)
        .ok()
        .filter(|record| record.version == RECORD_VERSION)
}

/// Whether the process that started at `start_time` still runs under `pid`.
fn alive(pid: u32, start_time: u64) -> bool {
    ProcessStat::read(pid)
        .is_ok_and(|stat| stat.start_time == start_time && !matches!(stat.state, b'Z' | b'X'))
}

fn within(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        if done() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(POLL);
    }
}

/// Make sure the live process under a record's pid is the one the record is about.
/// `Ok(None)` when it has ended meanwhile.
fn prove(record: &OwnerRecord) -> Result<Option<Proven>, String> {
    let gone = || !alive(record.pid, record.start_time);
    let unless_gone = |reason: String| if gone() { Ok(None) } else { Err(reason) };
    if !runs_as(record.pid, own_uid().map_err(|error| error.to_string())?) {
        return unless_gone("it runs as another user now".into());
    }
    let handle = match pidfd_open(record.pid) {
        Ok(handle) => handle,
        Err(error) => return unless_gone(format!("it cannot be signalled safely: {error}")),
    };
    // Looked at again now that the handle holds on to one process.
    if gone() {
        return Ok(None);
    }
    let case = match std::fs::read(format!("/proc/{}/environ", record.pid)) {
        Ok(environment) if carries(&environment, &record.token) => "recorded, token matches",
        Ok(_) => {
            return unless_gone(
                "it is recorded, but its environment can be read and does not carry the token of \
                 that owner"
                    .into(),
            );
        }
        Err(error) if error.kind() == ErrorKind::PermissionDenied => {
            "recorded, its environment cannot be read"
        }
        Err(error) => return unless_gone(format!("its environment: {error}")),
    };
    Ok(Some(Proven {
        pid: record.pid,
        handle,
        what: format!("pid {} (module {}): {case}", record.pid, record.module),
    }))
}

fn runs_as(pid: u32, uid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .is_ok_and(|status| only_user(&status, uid))
}

/// Whether the real, effective and saved user of a `status` file are all `uid`.
fn only_user(status: &str, uid: u32) -> bool {
    status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))
        .is_some_and(|line| {
            let users: Vec<_> = line.split_ascii_whitespace().take(3).collect();
            users.len() == 3 && users.iter().all(|user| user.parse() == Ok(uid))
        })
}

fn carries(environment: &[u8], token: &str) -> bool {
    let wanted = format!("{TOKEN_ENV}={token}");
    environment
        .split(|byte| *byte == 0)
        .any(|entry| entry == wanted.as_bytes())
}

fn pidfd_open(pid: u32) -> std::io::Result<OwnedFd> {
    // SAFETY: `pidfd_open` takes two integers and returns a descriptor or an error.
    let descriptor = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    let descriptor =
        i32::try_from(descriptor).map_err(|_| std::io::Error::other("invalid descriptor"))?;
    if descriptor < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: the call has just created the descriptor, and nothing else owns it.
    Ok(unsafe { OwnedFd::from_raw_fd(descriptor) })
}

fn signal(process: &Proven, number: libc::c_int) -> std::io::Result<()> {
    // SAFETY: a live pidfd, a signal number, no `siginfo` and no flags.
    let sent = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            process.handle.as_raw_fd(),
            number,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if sent == 0 {
        return Ok(());
    }
    Err(std::io::Error::last_os_error())
}

/// Whether the process behind the handle has ended.
fn ended(process: &Proven) -> bool {
    let mut poll = libc::pollfd {
        fd: process.handle.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one live `pollfd` and no waiting.
    unsafe { libc::poll(&raw mut poll, 1, 0) == 1 }
}

/// `SIGTERM` to all at once, `SIGKILL` to those still there after the grace.
fn stop(mut processes: Vec<Proven>, leftovers: &mut Leftovers) {
    for (number, wait, how) in [
        (libc::SIGTERM, STOP_GRACE, "stopped by SIGTERM"),
        (libc::SIGKILL, KILL_WAIT, "needed SIGKILL"),
    ] {
        for process in &processes {
            if let Err(error) = signal(process, number)
                && !ended(process)
            {
                tracing::warn!(pid = process.pid, %error, "signalling a left process");
            }
        }
        within(wait, || processes.iter().all(ended));
        processes.retain(|process| {
            let done = ended(process);
            if done {
                leftovers
                    .stopped
                    .push(format!("left process {}; {how}", process.what));
            }
            !done
        });
    }
    for process in processes {
        leftovers.undecided.push(format!(
            "left process {} is still there after SIGKILL, probably waiting for a device. Look at \
             it with `ps -o pid,stat,wchan,cmd -p {}` and run the command again once it is gone.",
            process.what, process.pid
        ));
    }
}

fn unsure(pid: u32, module: &str, reason: &str) -> String {
    format!(
        "pid {pid} (module {module}) was not touched: {reason}. Look at it with \
         `ps -o pid,user,lstart,cmd -p {pid}`; if it is left from this deployment, end it with \
         `kill {pid}` (`kill -KILL {pid}` if it stays) and run the command again."
    )
}

/// Processes without a record that carry a dead owner's token, or that are in the process
/// group of a recorded one and do not let us look. None of them is signalled.
fn strays(records: &Records, settled: &BTreeSet<u32>) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return vec!["cannot look for left processes: /proc cannot be listed".into()];
    };
    let mut found = Vec::new();
    for pid in entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
    {
        if pid == std::process::id() || settled.contains(&pid) {
            continue;
        }
        let Ok(stat) = ProcessStat::read(pid) else {
            continue;
        };
        if matches!(stat.state, b'Z' | b'X') {
            continue;
        }
        let reason = match std::fs::read(format!("/proc/{pid}/environ")) {
            Ok(environment) => records
                .tokens
                .iter()
                .any(|token| carries(&environment, token))
                .then_some("it carries the token of that owner but has no record"),
            Err(error) => (error.kind() == ErrorKind::PermissionDenied
                && records.groups.contains(&stat.process_group))
            .then_some(
                "it is in the process group of a recorded module, has no record and its \
                 environment cannot be read",
            ),
        };
        if let Some(reason) = reason {
            found.push(unsure(pid, "?", reason));
        }
    }
    found
}

/// Forget owners of which nothing is left. No signal.
fn remove(records: &Records) {
    for path in &records.files {
        if let Err(error) = std::fs::remove_file(path)
            && error.kind() != ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %error, "removing a record");
        }
    }
    for directory in &records.directories {
        if let Err(error) = std::fs::remove_dir(directory) {
            tracing::debug!(path = %directory.display(), %error, "keeping a record directory");
        }
        // Gone too once its last owner is: an empty directory fails while it is not.
        if let Some(identity) = directory.parent() {
            drop(std::fs::remove_dir(identity));
        }
    }
}

/// Sweep everything on record under `root`, when no owner is left to ask.
pub(super) fn stop_root(root: &Path) -> anyhow::Result<Option<Leftovers>> {
    let cache = std::fs::canonicalize(root)?.join(".reiny");
    let records = cache.join("records");
    if !records.try_exists()? {
        return Ok(None);
    }
    let _root = match lock_file(&cache.join("owner.lock")) {
        Ok(lock) => lock,
        Err(error) if held(&error) => return Ok(None),
        Err(error) => {
            return Err(error.context("the owner lock cannot be taken; nothing was looked for"));
        }
    };
    let shared = shared_directory();
    let mut leftovers = Leftovers::default();
    for identity in owners_below(&records, &mut leftovers) {
        let Some(name) = identity.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let mut owners = owners_below(&identity, &mut leftovers);
        // The lock directory holds the records of every root: only those of owners that
        // this directory knows are its own.
        let tokens: BTreeSet<_> = owners
            .iter()
            .filter_map(|owner| owner.file_name().map(OsStr::to_owned))
            .collect();
        let lock = private_directory(&shared)
            .and_then(|()| lock_file(&shared.join(format!("{name}.lock"))));
        match &lock {
            Ok(_) => owners.extend(
                owners_below(&shared.join(format!("{name}.records")), &mut leftovers)
                    .into_iter()
                    .filter(|owner| {
                        owner
                            .file_name()
                            .is_some_and(|token| tokens.contains(token))
                    }),
            ),
            // A running owner elsewhere: a copied directory carries the records of one.
            Err(error) if held(error) => {
                name_only(&owners, &mut leftovers);
                continue;
            }
            // A shared directory that cannot be used must not keep this root from stopping.
            Err(error) => tracing::warn!(%error, "the lock directory cannot be used"),
        }
        sweep(&owners, true, &mut leftovers);
    }
    log(&cache, &leftovers);
    let found = !(leftovers.stopped.is_empty()
        && leftovers.ended.is_empty()
        && leftovers.undecided.is_empty());
    Ok(found.then_some(leftovers))
}

/// Whether `lock_file` failed because somebody holds the lock.
fn held(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<TryLockError>(),
        Some(TryLockError::WouldBlock)
    )
}

/// Keep what was done in the deployment's log, whoever did it.
pub(super) fn log(cache: &Path, leftovers: &Leftovers) {
    for line in &leftovers.stopped {
        tracing::warn!("{line}");
    }
    for line in &leftovers.undecided {
        tracing::warn!("{line}");
    }
    for line in &leftovers.ended {
        tracing::info!("{line}");
    }
    let written = OpenOptions::new()
        .create(true)
        .append(true)
        .open(cache.join("owner.log"))
        .and_then(|mut file| {
            leftovers
                .stopped
                .iter()
                .chain(&leftovers.ended)
                .chain(&leftovers.undecided)
                .try_for_each(|line| writeln!(file, "reiny: {line}"))
        });
    if let Err(error) = written {
        tracing::warn!(%error, "writing the owner log");
    }
}

#[cfg(test)]
mod tests;
