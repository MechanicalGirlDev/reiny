use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::Read as _;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};

use super::{Command, Locks, Refusal, cannot_tell};

/// The first line of a lock file, before the boot, the pid namespace and the `stat` of the
/// process that was started.
#[cfg(target_os = "linux")]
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
                processes: holders(&path),
                path,
            });
        }
        let mut record = String::new();
        file.read_to_string(&mut record)
            .map_err(|error| unknown(&path, error))?;
        let processes =
            left_of_the_group(group_of(&record).map_err(|error| unknown(&path, error))?)
                .map_err(|error| unknown(&path, error))?
                .into_iter()
                .map(|process| process.pid)
                .collect::<Vec<_>>();
        if !processes.is_empty() {
            return Err(Blocker::Held {
                name: label(),
                processes,
                path,
            });
        }
        match name {
            Some(name) => locks
                .held
                .entry(name.clone())
                .or_default()
                .push(numbered(&file).map_err(|error| unknown(&path, error))?),
            None => others.push(file),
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
#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
struct Stat {
    state: char,
    parent: u32,
    group: u32,
    started: u64,
}

/// `pid (command) state parent group ... start-time`, where the command may hold anything.
#[cfg(target_os = "linux")]
fn parse(stat: &str) -> Option<Stat> {
    let (_, after) = stat.rsplit_once(')')?;
    let fields: Vec<_> = after.split_whitespace().collect();
    Some(Stat {
        state: fields.first()?.chars().next()?,
        parent: fields.get(1)?.parse().ok()?,
        group: fields.get(2)?.parse().ok()?,
        started: fields.get(19)?.parse().ok()?,
    })
}

#[cfg(target_os = "linux")]
fn stat_of(pid: u32) -> Option<Stat> {
    parse(&String::from_utf8_lossy(
        &std::fs::read(format!("/proc/{pid}/stat")).ok()?,
    ))
}

#[cfg(target_os = "linux")]
fn processes() -> std::io::Result<Vec<u32>> {
    Ok(std::fs::read_dir("/proc")?
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .collect())
}

/// The process group of this record, if its numbers still mean something here.
#[cfg(target_os = "linux")]
fn group_of(record: &str) -> std::io::Result<Option<u32>> {
    let mut lines = record.splitn(4, '\n');
    let (Some(FORM), Some(boot), Some(namespace), Some(stat)) =
        (lines.next(), lines.next(), lines.next(), lines.next())
    else {
        return Ok(None);
    };
    // Another boot, or a container whose numbers mean nothing here.
    if here()? != format!("{boot}\n{namespace}\n") {
        return Ok(None);
    }
    let (Some(leader), Some(then)) = (
        stat.split_whitespace()
            .next()
            .and_then(|pid| pid.parse::<u32>().ok()),
        parse(stat),
    ) else {
        return Ok(None);
    };
    if leader <= 1 || then.group != leader {
        return Ok(None);
    }
    // The number is not given out again while the group has a member, so a leader that
    // started at another time means that the group recorded here has ended.
    if stat_of(leader).is_some_and(|now| now.started != then.started) {
        return Ok(None);
    }
    Ok(Some(leader))
}

#[cfg(not(target_os = "linux"))]
fn group_of(_record: &str) -> std::io::Result<Option<u32>> {
    Ok(None)
}

#[derive(PartialEq, Eq)]
struct Process {
    pid: u32,
    started: u64,
    group: u32,
}

impl Process {
    #[cfg(target_os = "linux")]
    fn live(pid: u32) -> Option<Self> {
        let now = stat_of(pid)?;
        (!matches!(now.state, 'Z' | 'X')).then_some(Self {
            pid,
            started: now.started,
            group: now.group,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn live(_: u32) -> Option<Self> {
        None
    }
}

fn left_of_the_group(group: Option<u32>) -> std::io::Result<Vec<Process>> {
    #[cfg(target_os = "linux")]
    if let Some(group) = group {
        return Ok(processes()?
            .into_iter()
            .filter_map(Process::live)
            .filter(|p| p.group == group)
            .collect());
    }
    let _ = group;
    Ok(Vec::new())
}

struct Leftovers {
    name: String,
    path: PathBuf,
    group: Option<u32>,
    processes: Vec<Process>,
}

fn leftovers(path: PathBuf) -> Option<Leftovers> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .ok()?;
    file.metadata().ok()?.is_file().then_some(())?;
    let mut record = String::new();
    file.read_to_string(&mut record).ok()?;
    let group = group_of(&record).ok()?;
    let held = super::super::client::has_exclusive_holder(&file).ok()?;
    let mut processes = left_of_the_group(group).ok()?;
    if held && group.is_some() {
        processes.extend(holders(&path).into_iter().filter_map(Process::live));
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
    for left in std::fs::read_dir(directory)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|end| end == "lock"))
        .filter_map(leftovers)
    {
        if left.processes.is_empty() {
            lines.push(held_lock(&left.name, &left.path));
        }
        for process in left.processes {
            let pid = process.pid;
            let command = command_line(pid);
            let advice = if left.group == Some(process.group) {
                format!("put the robot in a safe pose first, then run `kill {pid}`")
            } else {
                "left the group; may be a guard that releases the hardware, check before you end it; put the robot in a safe pose first".to_owned()
            };
            if Process::live(pid).as_ref() == Some(&process) {
                let name = &left.name;
                lines.push(format!(
                    "{name}: pid {pid} ({command}) may still drive hardware; {advice}"
                ));
            }
        }
    }
    lines
}

/// The processes of this user that have `path` open, to name them.
fn holders(path: &Path) -> Vec<u32> {
    #[cfg(target_os = "linux")]
    if let (Ok(path), Ok(processes)) = (std::fs::canonicalize(path), processes()) {
        return processes
            .into_iter()
            .filter(|pid| *pid != std::process::id() && !is_starting(*pid))
            .filter(|pid| {
                std::fs::read_dir(format!("/proc/{pid}/fd")).is_ok_and(|open| {
                    open.flatten().any(|file| {
                        std::fs::read_link(file.path()).is_ok_and(|to| to == path)
                            && std::fs::read_to_string(format!(
                                "/proc/{pid}/fdinfo/{}",
                                file.file_name().to_string_lossy()
                            ))
                            .is_ok_and(|info| {
                                info.lines().any(|line| {
                                    line.starts_with("lock:")
                                        && line.contains("FLOCK")
                                        && line.contains("WRITE")
                                })
                            })
                    })
                })
            })
            .collect();
    }
    let _ = path;
    Vec::new()
}

/// Whether `pid` is a child of this process that has not yet run its program. Until its
/// `exec` it has a copy of every descriptor, the locks among them.
#[cfg(target_os = "linux")]
fn is_starting(pid: u32) -> bool {
    let line = |of: &str| std::fs::read(format!("/proc/{of}/cmdline")).ok();
    stat_of(pid).is_some_and(|stat| stat.parent == std::process::id())
        && line(&pid.to_string()) == line("self")
}

fn command_line(pid: u32) -> String {
    let line = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    let line: String = String::from_utf8_lossy(&line)
        .trim_end_matches('\0')
        .chars()
        .map(|c| if c == '\0' { ' ' } else { c })
        .flat_map(char::escape_debug)
        .take(80)
        .collect();
    if line.is_empty() {
        "command unknown".into()
    } else {
        line
    }
}
