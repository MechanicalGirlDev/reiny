use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Read as _;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};

use super::{Command, Locks, Refusal, cannot_tell};

/// The first line of a lock file, before the boot, the pid namespace and the `stat` of the
/// process that was started.
const FORM: &str = "reiny-gate 1";
/// The lowest number a lock is handed on with, out of the way of the numbers that programs
/// and shells pick for themselves; the next ones where the limit of open files is lower.
const NUMBERS: [RawFd; 5] = [900, 450, 225, 100, 10];
/// How many processes a refusal names.
const NAMED: usize = 3;

pub(super) enum Blocker {
    /// `name` is what the file belongs to; `processes` is empty where none can be seen.
    Held {
        name: String,
        path: PathBuf,
        processes: Vec<u32>,
    },
    Unknown(String),
}

impl Blocker {
    pub(super) fn refusal(&self) -> Refusal {
        Refusal {
            name: match self {
                Self::Held { name, .. } => Some(name.clone()),
                Self::Unknown(_) => None,
            },
            why: self.describe(),
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Unknown(why) => cannot_tell(why),
            Self::Held {
                name,
                path,
                processes,
            } if processes.is_empty() => format!(
                "{}; end it, then run `reiny apply` again",
                held_lock(name, path)
            ),
            Self::Held {
                name, processes, ..
            } => {
                let named: Vec<_> = processes
                    .iter()
                    .take(NAMED)
                    .map(|pid| format!("pid {pid} ({})", command_line(*pid)))
                    .collect();
                format!(
                    "a process of the previous run of {name} is still there: {}; end it, then run \
                     `reiny apply` again",
                    named.join(", ")
                )
            }
        }
    }
}

fn held_lock(name: &str, path: &Path) -> String {
    format!(
        "something of the previous run of {name} still holds {path} (`lsof {path}` shows it)",
        path = path.display().to_string().escape_debug()
    )
}

fn label(path: &Path) -> String {
    let stem = path.file_stem().unwrap_or_default().to_string_lossy();
    stem.rsplit_once('-')
        .map_or(&*stem, |(name, _)| name)
        .escape_debug()
        .to_string()
}

/// The file of the process `name`: readable, and different for every name.
fn file_name(name: &str) -> Result<String, Blocker> {
    let readable: String = name
        .rsplit('/')
        .next()
        .unwrap_or(name)
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .take(60)
        .collect();
    let digest = super::super::digest(name.as_bytes())
        .get(..16)
        .map(str::to_owned)
        .ok_or_else(|| Blocker::Unknown("no digest".into()))?;
    Ok(format!("{readable}-{digest}.lock"))
}

/// Lock the files of `names`, and with `everything` try every other file, too.
pub(super) fn look(
    directories: &[PathBuf; 2],
    names: &[String],
    everything: bool,
) -> Result<Locks, Blocker> {
    let unknown = |path: &Path, error: std::io::Error| {
        Blocker::Unknown(format!("{}: {error}", path.display()))
    };
    let mut wanted = Vec::new();
    for directory in directories {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)
            .map_err(|error| unknown(directory, error))?;
        for name in names {
            wanted.push((Some(name), directory.join(file_name(name)?)));
        }
    }
    if everything {
        let known: BTreeSet<_> = wanted.iter().map(|(_, path)| path.clone()).collect();
        for directory in directories {
            for entry in std::fs::read_dir(directory).map_err(|error| unknown(directory, error))? {
                let path = entry.map_err(|error| unknown(directory, error))?.path();
                if path.extension().is_some_and(|end| end == "lock") && !known.contains(&path) {
                    wanted.push((None, path));
                }
            }
        }
    }
    let mut locks = Locks::default();
    // Held until everything has been looked at.
    let mut others = Vec::new();
    let mut groups = Vec::new();
    let mut scan = Scan::default();
    for (name, path) in wanted {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(name.is_some())
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .map_err(|error| unknown(&path, error))?;
        let label = || name.cloned().unwrap_or_else(|| label(&path));
        // SAFETY: `flock` on a descriptor that is open.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::WouldBlock {
                return Err(unknown(&path, error));
            }
            return Err(Blocker::Held {
                name: label(),
                processes: scan
                    .holders(&path)
                    .iter()
                    .map(|process| process.pid)
                    .collect(),
                path,
            });
        }
        let mut record = String::new();
        file.read_to_string(&mut record)
            .map_err(|error| unknown(&path, error))?;
        let group = scan
            .group_of(&record)
            .map_err(|error| unknown(&path, error))?;
        let name_if_group = group.map(|_| label());
        match name {
            Some(name) => locks
                .held
                .entry(name.clone())
                .or_default()
                .push(numbered(&file).map_err(|error| unknown(&path, error))?),
            None => others.push(file),
        }
        if let Some((name, group)) = name_if_group.zip(group) {
            groups.push((name, path, group));
        }
    }
    // Don't take the snapshot until every record has been read under its gate lock.
    for (name, path, group) in groups {
        let members = scan.members(group).map_err(|error| unknown(&path, error))?;
        if !members.is_empty() {
            return Err(Blocker::Held {
                name,
                path,
                processes: members.iter().map(|p| p.pid).collect(),
            });
        }
    }
    Ok(locks)
}

/// A close-on-exec copy of the descriptor on a high number: the same open file, so the
/// same lock.
fn numbered(file: &File) -> std::io::Result<OwnedFd> {
    let mut error = std::io::Error::other("no number");
    for lowest in NUMBERS {
        // SAFETY: duplicates an open descriptor.
        let copy = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_DUPFD_CLOEXEC, lowest) };
        if copy >= 0 {
            // SAFETY: the descriptor was just made and nothing else has it.
            return Ok(unsafe { OwnedFd::from_raw_fd(copy) });
        }
        error = std::io::Error::last_os_error();
    }
    Err(error)
}

/// The boot and the pid namespace, in which a process ID means something.
fn here() -> std::io::Result<String> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let namespace = std::fs::read_link("/proc/self/ns/pid")?;
    Ok(format!("{}\n{}\n", boot.trim(), namespace.display()))
}

pub(super) fn hand_to(files: &[OwnedFd], command: &mut Command) {
    let descriptors: Vec<RawFd> = files.iter().map(std::os::fd::AsRawFd::as_raw_fd).collect();
    // Where this cannot be told, the file holds no group and the lock alone counts.
    #[cfg(target_os = "linux")]
    let header = here()
        .map(|here| format!("{FORM}\n{here}"))
        .unwrap_or_default();
    // SAFETY: `fcntl`, `open`, `read`, `close`, `ftruncate` and `pwrite` are
    // async-signal-safe, nothing is allocated, and the caller holds the descriptors open
    // until the spawn is done.
    unsafe {
        command.pre_exec(move || {
            for &descriptor in &descriptors {
                if libc::fcntl(descriptor, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                #[cfg(target_os = "linux")]
                record(descriptor, header.as_bytes());
            }
            Ok(())
        });
    }
}

/// Write who was started into the lock file, before it runs. A failure leaves the lock,
/// which is the first sign; it keeps no module from starting.
///
/// # Safety
/// Only for use between `fork` and `exec`: allocates nothing.
#[cfg(target_os = "linux")]
unsafe fn record(lock: RawFd, header: &[u8]) {
    let mut stat = [0_u8; 1024];
    // SAFETY: a constant path, a buffer of the stated length and descriptors that are open.
    unsafe {
        let own = libc::open(
            c"/proc/self/stat".as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        );
        if own < 0 {
            return;
        }
        let read = libc::read(own, stat.as_mut_ptr().cast(), stat.len());
        libc::close(own);
        let Ok(read) = usize::try_from(read) else {
            return;
        };
        let Ok(after) = libc::off_t::try_from(header.len()) else {
            return;
        };
        if libc::ftruncate(lock, 0) == 0 {
            libc::pwrite(lock, header.as_ptr().cast(), header.len(), 0);
            libc::pwrite(lock, stat.as_ptr().cast(), read, after);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Group(u32, u32); // process group, session

#[derive(Clone, Copy, PartialEq, Eq)]
struct Process {
    pid: u32,
    started: u64,
    group: Group,
}

struct Stat {
    process: Process,
    parent: u32,
    live: bool,
}

/// `pid (command) state parent group session ... start-time`.
fn parse(stat: &str) -> Option<Stat> {
    let (before, after) = stat.rsplit_once(')')?;
    let mut fields = after.split_whitespace();
    Some(Stat {
        live: !matches!(fields.next()?, "Z" | "X"),
        parent: fields.next()?.parse().ok()?,
        process: Process {
            pid: before.split_whitespace().next()?.parse().ok()?,
            group: Group(fields.next()?.parse().ok()?, fields.next()?.parse().ok()?),
            started: fields.nth(15)?.parse().ok()?,
        },
    })
}

fn stat_of(pid: u32) -> Option<Stat> {
    parse(&String::from_utf8_lossy(
        &std::fs::read(format!("/proc/{pid}/stat")).ok()?,
    ))
}

/// One fresh process view per look; descriptor inspection is needed only for a held lock.
#[derive(Default)]
struct Scan {
    here: String,
    stats: Option<BTreeMap<u32, Stat>>,
    locked: Option<BTreeMap<PathBuf, Vec<Process>>>,
}

impl Scan {
    fn group_of(&mut self, record: &str) -> std::io::Result<Option<Process>> {
        let Some(record) = record
            .strip_prefix(FORM)
            .and_then(|s| s.strip_prefix('\n'))
            .filter(|_| cfg!(target_os = "linux"))
        else {
            return Ok(None);
        };
        if self.here.is_empty() {
            self.here = here()?;
        }
        Ok(record
            .strip_prefix(&self.here)
            .and_then(parse)
            .map(|stat| stat.process)
            .filter(|p| p.pid > 1 && p.group.0 == p.pid))
    }

    fn stats(&mut self) -> std::io::Result<&BTreeMap<u32, Stat>> {
        if self.stats.is_none() {
            self.stats = Some(
                std::fs::read_dir("/proc")?
                    .filter_map(|entry| {
                        let pid = entry.ok()?.file_name().to_str()?.parse().ok()?;
                        Some((pid, stat_of(pid)?))
                    })
                    .collect(),
            );
        }
        Ok(self.stats.get_or_insert_with(BTreeMap::new))
    }

    fn members(&mut self, leader: Process) -> std::io::Result<Vec<Process>> {
        if is_gone(leader.pid) {
            return Ok(Vec::new());
        }
        let stats = self.stats()?;
        if stats
            .get(&leader.pid)
            .is_some_and(|now| now.process.started != leader.started)
        {
            return Ok(Vec::new());
        }
        Ok(stats
            .values()
            .filter(|s| s.live && s.process.group == leader.group)
            .map(|s| s.process)
            .collect())
    }

    fn holders(&mut self, path: &Path) -> &[Process] {
        if let Some(path) = path
            .canonicalize()
            .ok()
            .filter(|_| cfg!(target_os = "linux"))
        {
            if self.locked.is_none()
                && let Some(dir) = path.parent()
            {
                self.locked = Some(
                    self.stats()
                        .map(|stats| locked_fds(stats, dir))
                        .unwrap_or_default(),
                );
            }
            return self
                .locked
                .as_ref()
                .and_then(|locks| locks.get(&path))
                .map_or(&[], Vec::as_slice);
        }
        &[]
    }
}

fn is_gone(group: u32) -> bool {
    let Ok(group) = libc::pid_t::try_from(group) else {
        return false;
    };
    // SAFETY: signal 0 only asks whether the group exists; it is not delivered.
    (unsafe { libc::kill(-group, 0) }) == -1
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

struct Leftovers {
    name: String,
    path: PathBuf,
    group: Option<Group>,
    processes: Vec<Process>,
}

fn leftovers(scan: &mut Scan, path: PathBuf) -> Option<Leftovers> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .ok()?;
    file.metadata().ok()?.is_file().then_some(())?;
    let mut record = String::new();
    file.read_to_string(&mut record).ok()?;
    let leader = scan.group_of(&record).ok()?;
    let held = super::super::client::has_exclusive_holder(&file).ok()?;
    let mut processes = leader
        .map(|p| scan.members(p))
        .transpose()
        .ok()?
        .unwrap_or_default();
    let group = processes.first().map(|p| p.group);
    if held && leader.is_some() {
        processes.extend_from_slice(scan.holders(&path));
        processes.sort_unstable_by_key(|process| process.pid);
        processes.dedup_by_key(|process| process.pid);
    }
    (held || !processes.is_empty()).then(|| Leftovers {
        name: label(&path),
        path,
        group,
        processes,
    })
}

pub(super) fn stop_lines(directory: &Path) -> Vec<String> {
    let mut lines = Vec::new();
    let mut scan = Scan::default();
    for left in std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|end| end == "lock"))
        .filter_map(|path| leftovers(&mut scan, path))
    {
        if left.processes.is_empty() {
            lines.push(held_lock(&left.name, &left.path));
        }
        for process in left.processes {
            let pid = process.pid;
            let command = command_line(pid);
            let advice = if left.group == Some(process.group) {
                format!(
                    "put the robot in a safe pose first; if it is still running after a few seconds, run `kill {pid}`"
                )
            } else {
                "left the group; may be a guard that releases the hardware, check before you end it; put the robot in a safe pose first".to_owned()
            };
            if stat_of(pid).is_some_and(|s| s.live && s.process == process) {
                let name = &left.name;
                lines.push(format!(
                    "{name}: pid {pid} ({command}) may still drive hardware; {advice}"
                ));
            }
        }
    }
    lines
}

fn locked_fds(stats: &BTreeMap<u32, Stat>, directory: &Path) -> BTreeMap<PathBuf, Vec<Process>> {
    let this = std::process::id();
    let mut locked = BTreeMap::<_, Vec<_>>::new();
    for (&pid, stat) in stats {
        if !stat.live
            || pid == this
            || stat.parent == this
                && std::fs::read(format!("/proc/{pid}/cmdline")).ok()
                    == std::fs::read("/proc/self/cmdline").ok()
        {
            continue;
        }
        let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            let Ok(path) = std::fs::read_link(fd.path()) else {
                continue;
            };
            if path.parent() == Some(directory)
                && path.extension().is_some_and(|end| end == "lock")
                && std::fs::read_to_string(format!(
                    "/proc/{pid}/fdinfo/{}",
                    fd.file_name().to_string_lossy()
                ))
                .is_ok_and(|info| {
                    info.lines().any(|line| {
                        line.starts_with("lock:")
                            && line.contains("FLOCK")
                            && line.contains("WRITE")
                    })
                })
            {
                locked.entry(path).or_default().push(stat.process);
            }
        }
    }
    locked
}

fn command_line(pid: u32) -> String {
    let line = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    let line: String = String::from_utf8_lossy(&line)
        .trim_end_matches('\0')
        .chars()
        .map(|c| if c == '\0' { ' ' } else { c })
        .flat_map(|c| {
            c.escape_debug()
                .skip(usize::from(matches!(c, '\'' | '"' | '\\')))
        })
        .take(80)
        .collect();
    if line.is_empty() {
        "command unknown".into()
    } else {
        line
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_has_a_session_even_when_the_command_contains_parentheses() -> anyhow::Result<()> {
        let stat = parse("50 (two ) spaces) S 17 50 12 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 998 0");
        let stat = stat.ok_or_else(|| anyhow::anyhow!("stat was not parsed"))?;
        assert_eq!(stat.process.pid, 50);
        assert_eq!(stat.process.group.0, 50);
        assert_eq!(stat.process.group.1, 12);
        assert_eq!(stat.process.started, 998);
        Ok(())
    }
}
