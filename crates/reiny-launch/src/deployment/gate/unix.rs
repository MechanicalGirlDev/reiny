use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Read as _;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::{Cleanup, CleanupReport, Command, Locks, Refusal, cannot_tell, finished};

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
                "{}; run `reiny stop`, end anything it still names by hand, then run `reiny apply` again",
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
                    "a process of the previous run of {name} is still there: {}; run `reiny stop`, end anything it still names by hand, \
                     then run `reiny apply` again",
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
    let state = fields.next()?;
    let parent = fields.next()?.parse().ok()?;
    let group = Group(fields.next()?.parse().ok()?, fields.next()?.parse().ok()?);
    let threads: u32 = fields.nth(13)?.parse().ok()?;
    Some(Stat {
        // The leader can be a zombie while its other threads are still driving hardware.
        live: state != "X" && (state != "Z" || threads >= 2),
        parent,
        process: Process {
            pid: before.split_whitespace().next()?.parse().ok()?,
            group,
            started: fields.nth(1)?.parse().ok()?,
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
        if is_gone(leader.pid)
            && !stat_of(leader.pid).is_some_and(|s| s.live && s.process.started == leader.started)
        {
            return Ok(Vec::new());
        }
        let stats = self.stats()?;
        let live_leader = stats.get(&leader.pid).filter(|s| s.live);
        if live_leader.is_some_and(|s| s.process.started != leader.started) {
            return Ok(Vec::new());
        }
        Ok(stats
            .values()
            .filter(|s| {
                s.live
                    && (s.process.group == leader.group
                        || live_leader.is_some_and(|owner| {
                            s.process.pid == leader.pid
                                || owner.process.group.0 == leader.pid
                                    && s.process.group.0 == leader.pid
                        }))
            })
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
    leader: Option<Process>,
    held: bool,
    processes: Vec<Process>,
}

fn open_record(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

fn recorded(scan: &mut Scan, file: &mut File) -> std::io::Result<Option<Process>> {
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular lock file"));
    }
    let mut record = String::new();
    file.read_to_string(&mut record)?;
    scan.group_of(&record)
}

fn leftovers(scan: &mut Scan, path: PathBuf) -> std::io::Result<Option<Leftovers>> {
    let mut file = open_record(&path)?;
    let leader = recorded(scan, &mut file)?;
    let held = super::super::client::has_exclusive_holder(&file)?;
    let mut processes = leader
        .map(|p| scan.members(p))
        .transpose()?
        .unwrap_or_default();
    if held && leader.is_some() {
        processes.extend_from_slice(scan.holders(&path));
        processes.sort_unstable_by_key(|p| p.pid);
        processes.dedup_by_key(|p| p.pid);
    }
    Ok((held || !processes.is_empty()).then(|| Leftovers {
        name: label(&path),
        path,
        leader,
        held,
        processes,
    }))
}

fn look_leftovers(directory: &Path, pending: &mut Vec<String>) -> Vec<Leftovers> {
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) => {
            if error.kind() != std::io::ErrorKind::NotFound {
                pending.push(format!(
                    "cannot check processes of the previous run: {error}"
                ));
            }
            return Vec::new();
        }
    };
    let mut scan = Scan::default();
    let mut found = Vec::new();
    for entry in entries {
        match entry {
            Ok(entry) if entry.path().extension().is_some_and(|end| end == "lock") => {
                match leftovers(&mut scan, entry.path()) {
                    Ok(Some(left)) => found.push(left),
                    Ok(None) => {}
                    Err(error) => pending.push(format!(
                        "cannot check {}: {error}",
                        entry.path().display().to_string().escape_debug()
                    )),
                }
            }
            Ok(_) => {}
            Err(error) => pending.push(format!("cannot read a previous process record: {error}")),
        }
    }
    found
}

fn cleanup_lock(
    root: &Path,
    confirmed: Option<&str>,
    first: Instant,
) -> Result<Option<File>, Vec<String>> {
    let owner_path = root.join(".reiny/owner.lock");
    let open = |write| {
        OpenOptions::new()
            .read(true)
            .write(write)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&owner_path)
    };
    // Even without a usable owner lock we may report observations, but never signal.
    let lock = open(true).or_else(|_| open(false)).ok();
    if lock
        .as_ref()
        .is_some_and(|f| !f.metadata().is_ok_and(|m| m.is_file()))
    {
        return Err(vec!["cannot verify the deployment owner lock".into()]);
    }
    while let Some(lock) = &lock {
        match lock.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) if confirmed.is_some_and(|old| {
                super::super::DeploymentClient::endpoint(root).ok().flatten().is_some_and(|owner| owner.owner_generation() != old)
            }) => return Err(Vec::new()),
            Err(std::fs::TryLockError::WouldBlock) if Instant::now() < first => std::thread::sleep(Duration::from_millis(5)),
            Err(_) => return Err(vec!["an owner or another `reiny stop` holds the deployment lock; could not check previous processes".into()]),
        }
    }
    Ok(lock)
}

// Signal history holds the time of a successful TERM and whether KILL was sent.
type Sighting = (Process, String, Option<(Instant, bool)>, bool, bool);

pub(super) fn stop_leftovers(
    root: &Path,
    confirmed: Option<&str>,
    first: Instant,
    end: Instant,
    grace: Duration,
    send: &std::sync::mpsc::SyncSender<CleanupReport>,
) -> Cleanup {
    let answered = confirmed.is_some();
    let lock = match cleanup_lock(root, confirmed, first) {
        Ok(lock) => lock,
        Err(lines) => return finished(!answered, lines),
    };
    let mut began = None;
    let mut seen = BTreeMap::<_, Sighting>::new();
    let mut guard_until = None;
    let mut clear = false;
    loop {
        let mut pending = Vec::new();
        let left = look_leftovers(&root.join(".reiny/alive"), &mut pending);
        let now = Instant::now();
        let start = *began.get_or_insert(now);
        if start >= first {
            return finished(
                !answered,
                vec!["could not finish looking for previous processes".into()],
            );
        }

        let no_records = left.is_empty();
        let mut kill = start + grace + super::TERM_GRACE;
        if grace == super::TERM_GRACE {
            kill = kill.min(end.checked_sub(super::FIRST).unwrap_or(end));
        }
        let term = (start + grace).min(kill);
        let retry_forks = !answered || seen.values().any(|entry| entry.4);
        let (mut candidate, mut fresh) = (false, false);
        for module in left {
            if module.held && module.processes.is_empty() {
                pending.push(held_lock(&module.name, &module.path));
            }
            for process in module.processes {
                let leader = module.leader.filter(|leader| leader.group == process.group);
                let entry = seen
                    .entry((process.pid, process.started))
                    .or_insert_with(|| {
                        fresh |= retry_forks && leader.is_some();
                        let (pid, name) = (process.pid, &module.name);
                        (
                            process,
                            format!("{name}: pid {pid} ({})", command_line(pid)),
                            None,
                            module.leader.is_some() && leader.is_none(),
                            false,
                        )
                    });
                if lock.is_some()
                    && cfg!(target_os = "linux")
                    && let Some(leader) = leader
                {
                    // Even a late arrival must get its own grace period after TERM.
                    let stage = match entry.2 {
                        None => usize::from(now >= term),
                        Some((terminated_at, false))
                            if now >= kill && now >= terminated_at + Duration::from_secs(1) =>
                        {
                            2
                        }
                        _ => 0,
                    };
                    if (stage != 0 || !entry.4)
                        && let Some(sent) =
                            signal_leftover(root, &module.path, leader, process, stage, end, Some)
                    {
                        entry.4 = true;
                        if sent {
                            entry.2 = Some((
                                entry.2.map_or_else(Instant::now, |(term, _)| term),
                                stage == 2,
                            ));
                        }
                    }
                    candidate |= entry.4;
                }
            }
        }
        let (mut ended, live, stuck, guard) = describe_seen(seen.values(), &mut pending);
        if stuck {
            guard_until = None;
        } else if !answered && seen.values().any(|entry| entry.4) {
            guard_until.get_or_insert(now + Duration::from_secs(2));
        }
        let guarding = guard && guard_until.is_some_and(|until| now < until);
        let drained = no_records && !live;
        let settled = answered && (now.saturating_duration_since(start)).as_millis() >= 500
            || !answered && now >= term;
        let only_named = !candidate && !stuck && !fresh && !guarding && !pending.is_empty();
        if drained && (clear || seen.is_empty()) || only_named && settled || now >= end {
            let failed = !pending.is_empty() && (!answered || stuck);
            ended.extend(pending);
            return finished(failed, ended);
        }
        clear = drained;
        ended.extend(pending);
        if send.send(CleanupReport::Seen(ended, stuck)).is_err() {
            return Err(Vec::new());
        }
        std::thread::sleep(Duration::from_millis(75));
    }
}

#[cfg(target_os = "linux")]
#[derive(Default)]
pub(super) struct StartCleanup {
    signalled: BTreeMap<(u32, u64), (Process, String, Instant, usize)>,
    announced: Option<Instant>,
}
#[cfg(target_os = "linux")]
impl StartCleanup {
    pub(super) fn reap(&mut self) -> Option<Blocker> {
        self.signalled.retain(|_, (process, name, _, stage)| {
            let alive = still_running(*process);
            if !alive {
                let how = if *stage == 2 { "SIGKILL" } else { "SIGTERM" };
                tracing::warn!(target: "reiny_leftovers", "leftover cleanup: {name} ended after {how}");
            }
            alive
        });
        let (_, name, _, _) = self.signalled.values().next()?;
        Some(Blocker::Unknown(format!("{name} is still running")))
    }
    pub(super) fn signal(
        &mut self,
        directories: &[PathBuf; 2],
        blocker: &Blocker,
        end: Instant,
        cancel: &std::sync::Mutex<bool>,
    ) {
        let root = directories[0].parent().and_then(Path::parent);
        let Some(root) = root else {
            return;
        };
        if self.announced.is_none() && matches!(blocker, Blocker::Held { .. }) {
            const NOTICE: &[u8] = b"leftover cleanup: Processes of the previous run are still there; reiny will end verified leftovers in about 5 s. Put the robot in a safe pose now.\n";
            if std::io::Write::write_all(&mut std::io::stderr(), NOTICE).is_ok() {
                self.announced = Some(Instant::now());
            }
        }
        match self.announced {
            Some(at) if at.elapsed() >= super::OWNER_LOSS_GRACE => {}
            _ => return,
        }
        let modules = directories
            .iter()
            .flat_map(|dir| look_leftovers(dir, &mut Vec::new()));
        for module in modules {
            let Some(leader) = module.leader else {
                continue;
            };
            for process in module.processes {
                if process.group != leader.group {
                    continue;
                }
                let pid = process.pid;
                let key = (pid, process.started);
                let stage = match self.signalled.get(&key) {
                    None => 1,
                    Some((_, _, term, 1)) if term.elapsed() >= super::TERM_GRACE => 2,
                    _ => continue,
                };
                let description = format!("{}: pid {pid} ({})", module.name, command_line(pid));
                let permit = |()| {
                    let lock = cancel.lock().ok()?;
                    (!*lock).then_some(lock)
                };
                if signal_leftover(root, &module.path, leader, process, stage, end, permit)
                    == Some(true)
                {
                    self.signalled
                        .insert(key, (process, description, Instant::now(), stage));
                }
            }
        }
    }
}

fn describe_seen<'a>(
    seen: impl Iterator<Item = &'a Sighting>,
    pending: &mut Vec<String>,
) -> (Vec<String>, bool, bool, bool) {
    let mut ended = Vec::new();
    let (mut live, mut stuck, mut guard) = (false, false, false);
    for &(process, ref name, stage, outside, verified) in seen {
        if still_running(process) {
            live = true;
            stuck |= verified;
            guard |= outside;
            let advice = if outside {
                "left the group; may be a guard that releases the hardware; check before you end it"
            } else {
                "could not be confirmed stopped"
            };
            pending.push(format!(
                "{name} may still drive hardware; {advice}; put the robot in a safe pose first"
            ));
        } else {
            let how = match stage {
                None => "by itself",
                Some((_, false)) => "after SIGTERM",
                Some((_, true)) => "after SIGKILL",
            };
            ended.push(format!("{name} ended {how}"));
        }
    }
    (ended, live, stuck, guard)
}

fn still_running(process: Process) -> bool {
    match std::fs::read(format!("/proc/{}/stat", process.pid)) {
        Ok(bytes) => parse(&String::from_utf8_lossy(&bytes))
            .is_none_or(|s| s.live && s.process.started == process.started),
        Err(e) => e.kind() != std::io::ErrorKind::NotFound,
    }
}

#[cfg(not(target_os = "linux"))]
fn signal_leftover<T>(
    _: &Path,
    _: &Path,
    _: Process,
    _: Process,
    _: usize,
    _: Instant,
    _: impl FnOnce(()) -> Option<T>,
) -> Option<bool> {
    None
}

#[cfg(target_os = "linux")]
fn signal_leftover<T>(
    root: &Path,
    path: &Path,
    leader: Process,
    process: Process,
    stage: usize,
    end: Instant,
    permit: impl FnOnce(()) -> Option<T>,
) -> Option<bool> {
    let Ok(pid) = libc::pid_t::try_from(process.pid) else {
        return None;
    };
    if !verified(root, path, leader, process) {
        return None;
    }
    // SAFETY: pidfd_open takes only a PID and flags; success transfers a new descriptor.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    let Ok(raw) = RawFd::try_from(raw) else {
        return None;
    };
    if raw < 0 {
        return None;
    }
    // SAFETY: this descriptor was opened above and has not been handed to anybody else.
    let pidfd = unsafe { OwnedFd::from_raw_fd(raw) };
    if !verified(root, path, leader, process) {
        return None;
    }
    let deliver = |signal: libc::c_int| {
        // SAFETY: the descriptor pins the checked process; no siginfo is supplied.
        unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                pidfd.as_raw_fd(),
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            ) == 0
        }
    };
    if !deliver(0) {
        return None;
    }
    let _permission = permit(())?;
    if Instant::now() >= end {
        return None;
    }
    Some(if stage == 0 {
        false
    } else if stage == 2 {
        deliver(libc::SIGKILL)
    } else {
        let sent = deliver(libc::SIGTERM);
        if sent {
            deliver(libc::SIGCONT);
        }
        sent
    })
}

#[cfg(target_os = "linux")]
fn verified(root: &Path, path: &Path, leader: Process, process: Process) -> bool {
    let mut ancestor = std::process::id();
    while ancestor != 0 {
        if process.pid == ancestor {
            return false;
        }
        let Some(stat) = stat_of(ancestor) else {
            return false;
        };
        ancestor = stat.parent;
    }
    let valid_leader = match std::fs::read(format!("/proc/{}/stat", leader.pid)) {
        Ok(stat) => parse(&String::from_utf8_lossy(&stat))
            .is_some_and(|s| s.process.started == leader.started),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    };
    valid_leader
        && stat_of(process.pid).is_some_and(|s| s.live && s.process == process)
        && open_record(path)
            .and_then(|mut f| recorded(&mut Scan::default(), &mut f))
            .ok()
            == Some(Some(leader))
        && belongs_to(root, path, process.pid)
}

#[cfg(target_os = "linux")]
fn belongs_to(root: &Path, path: &Path, pid: u32) -> bool {
    use std::os::unix::{ffi::OsStrExt as _, fs::MetadataExt as _};
    let generations = root.join(".reiny/generations");
    if ["cmdline", "environ"].iter().any(|part| {
        std::fs::read(format!("/proc/{pid}/{part}")).is_ok_and(|bytes| {
            bytes.split(|b| *b == 0).any(|item| {
                item.splitn(2, |b| *b == b'=').any(|value| {
                    let value = Path::new(std::ffi::OsStr::from_bytes(value));
                    value.strip_prefix(&generations).is_ok_and(|tail| {
                        !tail.as_os_str().is_empty()
                            && tail
                                .components()
                                .all(|c| matches!(c, std::path::Component::Normal(_)))
                    })
                })
            })
        })
    }) {
        return true;
    }
    if path.parent() != Some(root.join(".reiny/alive").as_path()) {
        return false;
    }
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    let key = format!(
        "{:02x}:{:02x}:{}",
        libc::major(metadata.dev()),
        libc::minor(metadata.dev()),
        metadata.ino()
    );
    std::fs::read_dir(format!("/proc/{pid}/fdinfo")).is_ok_and(|entries| {
        entries.flatten().any(|fd| {
            std::fs::read_to_string(fd.path()).is_ok_and(|info| {
                info.lines().any(|line| {
                    let fields: Vec<_> = line.split_ascii_whitespace().collect();
                    fields.first() == Some(&"lock:")
                        && fields.get(2) == Some(&"FLOCK")
                        && fields.get(4) == Some(&"WRITE")
                        && fields.get(6) == Some(&key.as_str())
                })
            })
        })
    })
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
