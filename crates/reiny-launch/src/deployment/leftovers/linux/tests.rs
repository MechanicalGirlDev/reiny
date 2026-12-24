//! The sweep against real processes. Every record directory is one of the test's own, and only
//! processes the test started are named in a record.

#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, Stdio};

use reiny_core::owner_record::create_private_directory;

use super::*;

struct Deployment {
    root: tempfile::TempDir,
    /// Its own, so that tests running side by side do not find each other's processes.
    token: String,
    owner: PathBuf,
}

impl Deployment {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let token = format!(
            "leftover-test-{}",
            root.path().file_name().unwrap().to_string_lossy()
        );
        let owner = root.path().join("identity").join(&token);
        create_private_directory(&owner).unwrap();
        Self { root, token, owner }
    }

    fn record(&self, process: &Process) -> OwnerRecord {
        let record = OwnerRecord::of(process.0.id(), "m", &self.token).unwrap();
        record.write(&self.owner).unwrap();
        record
    }

    fn put(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.owner.join(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        path
    }

    fn sweep(&self) -> Leftovers {
        let mut leftovers = Leftovers::default();
        sweep(std::slice::from_ref(&self.owner), true, &mut leftovers);
        leftovers
    }
}

struct Process(Child);

impl Process {
    /// Run `script`, which must print a line once it is as it should be.
    fn start(token: Option<&str>, script: &str) -> Self {
        let mut command = Command::new("sh");
        command
            .args(["-c", script])
            .process_group(0)
            .stdout(Stdio::piped())
            .env_remove(TOKEN_ENV);
        if let Some(token) = token {
            command.env(TOKEN_ENV, token);
        }
        let mut child = command.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(!line.is_empty(), "{script} said nothing");
        Self(child)
    }

    fn sleeping(token: Option<&str>) -> Self {
        Self::start(token, "echo up; exec sleep 60")
    }

    /// Like a program with file capabilities: its environment cannot be read.
    fn unreadable(token: Option<&str>) -> Self {
        let process = Self::start(token, &format!("exec {UNDUMPABLE}"));
        let environ = format!("/proc/{}/environ", process.0.id());
        assert_eq!(
            std::fs::read(environ).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        process
    }

    fn running(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }

    fn signal(&mut self) -> Option<i32> {
        self.0.wait().unwrap().signal()
    }
}

/// `prctl(PR_SET_DUMPABLE, 0)`, then wait.
const UNDUMPABLE: &str = "python3 -c 'import ctypes, time; ctypes.CDLL(None).prctl(4, 0, 0, 0, 0); \
     print(\"up\", flush=True); time.sleep(60)'";

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[track_caller]
fn one_line<'a>(lines: &'a [String], holds: &str) -> &'a str {
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains(holds), "{lines:?}");
    &lines[0]
}

#[test]
fn a_recorded_process_with_the_token_is_stopped_and_forgotten() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    deployment.record(&process);
    let leftovers = deployment.sweep();
    assert_eq!(leftovers.failure(), None);
    let line = one_line(&leftovers.stopped, "recorded, token matches");
    assert!(line.contains("stopped by SIGTERM"), "{line}");
    assert_eq!(process.signal(), Some(libc::SIGTERM));
    assert!(!deployment.owner.exists());
}

#[test]
fn one_that_ignores_sigterm_is_killed() {
    let deployment = Deployment::new();
    let mut process = Process::start(
        Some(&deployment.token),
        "trap '' TERM; echo up; exec sleep 60",
    );
    deployment.record(&process);
    let leftovers = deployment.sweep();
    assert_eq!(leftovers.failure(), None);
    one_line(&leftovers.stopped, "needed SIGKILL");
    assert_eq!(process.signal(), Some(libc::SIGKILL));
}

#[test]
fn one_that_is_ending_by_itself_is_left_to_finish() {
    let deployment = Deployment::new();
    let marker = deployment.root.path().join("ended");
    // As a module does that the owner's pipe reached: it is releasing its hardware.
    let mut process = Process::start(
        Some(&deployment.token),
        &format!(
            "trap 'echo signalled >{0}; exit 1' TERM; echo up; sleep 0.5; echo itself >{0}",
            marker.display()
        ),
    );
    deployment.record(&process);
    let leftovers = deployment.sweep();
    assert_eq!(leftovers.failure(), None);
    assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
    one_line(&leftovers.ended, "(module m) ended by itself");
    assert_eq!(process.signal(), None);
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "itself\n");
}

/// The stop of a live owner looks once more; a disk that does not answer must not hold it.
#[test]
fn the_end_of_an_owner_gives_up_on_a_log_that_cannot_be_written() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    deployment.record(&process);
    let cache = deployment.root.path().join("cache");
    create_private_directory(&cache).unwrap();
    let pipe = Command::new("mkfifo").arg(cache.join("owner.log")).status();
    assert!(pipe.unwrap().success());
    let records = super::super::OwnerRecords {
        cache,
        token: deployment.token.clone(),
        directories: vec![deployment.owner.clone()],
    };
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || drop(sender.send(records.finish())));
    let leftovers = receiver.recv_timeout(Duration::from_secs(40)).unwrap();
    let failure = leftovers.failure().unwrap();
    assert!(failure.contains("did not finish"), "{failure}");
    assert_eq!(process.signal(), Some(libc::SIGTERM));
}

#[test]
fn a_token_that_can_be_read_and_is_not_ours_protects_the_process() {
    for token in [None, Some("somebody-else")] {
        let deployment = Deployment::new();
        let mut process = Process::sleeping(token);
        deployment.record(&process);
        let leftovers = deployment.sweep();
        assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
        let line = one_line(&leftovers.undecided, "does not carry the token");
        assert!(
            line.contains(&format!("`kill {}`", process.0.id())),
            "{line}"
        );
        assert!(process.running());
        assert!(deployment.owner.exists(), "the record is still needed");
    }
}

#[test]
fn a_recorded_process_whose_environment_cannot_be_read_is_stopped() {
    let deployment = Deployment::new();
    let mut process = Process::unreadable(Some(&deployment.token));
    deployment.record(&process);
    let leftovers = deployment.sweep();
    assert_eq!(leftovers.failure(), None);
    one_line(
        &leftovers.stopped,
        "recorded, its environment cannot be read",
    );
    assert_eq!(process.signal(), Some(libc::SIGTERM));
}

#[test]
fn the_token_without_a_record_is_named_and_not_signalled() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    let leftovers = deployment.sweep();
    assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
    let line = one_line(&leftovers.undecided, "has no record");
    assert!(line.contains(&format!("pid {} ", process.0.id())), "{line}");
    assert!(process.running());

    // At the end of a live owner only what has a record is its business.
    let mut own = Leftovers::default();
    sweep(std::slice::from_ref(&deployment.owner), false, &mut own);
    assert_eq!(own.failure(), None);
    assert!(process.running());
}

#[test]
fn an_unreadable_process_in_a_recorded_group_is_named_and_not_signalled() {
    let deployment = Deployment::new();
    // The module and, in its group, a helper that lets nobody look.
    let mut module = Process::start(
        Some(&deployment.token),
        &format!("{UNDUMPABLE} >&2 & echo $!; exec sleep 60 2>&-"),
    );
    deployment.record(&module);
    let group = module.0.id();
    let helper = within_group(group);
    let leftovers = deployment.sweep();
    assert_eq!(module.signal(), Some(libc::SIGTERM));
    let line = one_line(&leftovers.undecided, "process group of a recorded module");
    assert!(line.contains(&format!("pid {helper} ")), "{line}");
    assert!(ProcessStat::read(helper).is_ok_and(|stat| stat.state != b'Z'));
    // Ours to clean up.
    assert!(
        Command::new("kill")
            .args(["-KILL", &helper.to_string()])
            .status()
            .unwrap()
            .success()
    );
}

/// The one other process of `group`, once its environment is closed.
fn within_group(group: u32) -> u32 {
    let mut found = None;
    within(Duration::from_secs(10), || {
        found = std::fs::read_dir("/proc")
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
            .find(|pid| {
                *pid != group
                    && ProcessStat::read(*pid).is_ok_and(|stat| stat.process_group == group)
                    && std::fs::read(format!("/proc/{pid}/environ"))
                        .is_err_and(|error| error.kind() == ErrorKind::PermissionDenied)
            });
        found.is_some()
    });
    found.unwrap()
}

#[test]
fn another_process_under_a_recorded_pid_is_not_touched() {
    for (start_offset, boot) in [(1, None), (0, Some("another-boot"))] {
        let deployment = Deployment::new();
        let mut stranger = Process::sleeping(None);
        let mut record = OwnerRecord::of(stranger.0.id(), "m", &deployment.token).unwrap();
        record.start_time += start_offset;
        if let Some(boot) = boot {
            record.boot_id = boot.into();
        }
        record.write(&deployment.owner).unwrap();
        let leftovers = deployment.sweep();
        assert_eq!(leftovers.failure(), None);
        assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
        assert!(stranger.running());
        assert!(!deployment.owner.exists(), "a stale record is removed");
    }
}

#[test]
fn the_start_time_is_compared_again_once_the_handle_is_held() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    let mut record = OwnerRecord::of(process.0.id(), "m", &deployment.token).unwrap();
    // As if the pid had been reused between the first look and the handle.
    record.start_time += 1;
    assert!(prove(&record).unwrap().is_none());
    assert!(process.running());
}

#[test]
fn a_damaged_record_of_a_live_process_cannot_be_told() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    let record = OwnerRecord::of(process.0.id(), "m", &deployment.token).unwrap();
    let name = format!("{}-{}", record.pid, record.start_time);
    for file in [format!("{name}.json"), format!("{name}.99.tmp")] {
        let path = deployment.put(&file, b"{\"version\":1,");
        let leftovers = deployment.sweep();
        assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
        one_line(&leftovers.undecided, "is damaged");
        assert!(process.running());
        std::fs::remove_file(path).unwrap();
    }
    // Once the process is gone, so is the doubt.
    deployment.put(&format!("{name}.json"), b"");
    drop(process);
    let leftovers = deployment.sweep();
    assert_eq!(leftovers.failure(), None);
    assert!(!deployment.owner.exists());
}

#[test]
fn a_record_others_could_have_written_is_not_believed() {
    let deployment = Deployment::new();
    let mut process = Process::sleeping(Some(&deployment.token));
    let record = deployment.record(&process);
    let path = deployment
        .owner
        .join(format!("{}-{}.json", record.pid, record.start_time));
    let refused = |holds: &str, process: &mut Process| {
        let leftovers = deployment.sweep();
        assert!(leftovers.stopped.is_empty(), "{:?}", leftovers.stopped);
        assert!(
            leftovers.undecided.iter().any(|line| line.contains(holds)),
            "{:?}",
            leftovers.undecided
        );
        assert!(process.running());
    };

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o622)).unwrap();
    refused("is damaged", &mut process);

    let elsewhere = deployment.root.path().join("elsewhere");
    std::fs::rename(&path, &elsewhere).unwrap();
    std::fs::set_permissions(&elsewhere, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &path).unwrap();
    refused("is damaged", &mut process);
    std::fs::remove_file(&path).unwrap();
    std::fs::rename(&elsewhere, &path).unwrap();

    std::fs::set_permissions(&deployment.owner, std::fs::Permissions::from_mode(0o770)).unwrap();
    refused("cannot be read or trusted", &mut process);
    std::fs::set_permissions(&deployment.owner, std::fs::Permissions::from_mode(0o700)).unwrap();

    let real = deployment.root.path().join("real");
    std::fs::rename(&deployment.owner, &real).unwrap();
    std::os::unix::fs::symlink(&real, &deployment.owner).unwrap();
    refused("cannot be read or trusted", &mut process);
}

#[test]
fn a_file_that_is_no_record_cannot_be_told() {
    let deployment = Deployment::new();
    deployment.put("notes", b"");
    let leftovers = deployment.sweep();
    one_line(&leftovers.undecided, "not a record");
}

#[test]
fn a_user_is_ours_only_in_all_three_ways() {
    assert!(only_user("Name:\tx\nUid:\t7\t7\t7\t7\n", 7));
    for status in [
        "Uid:\t7\t0\t7\t7\n",
        "Uid:\t0\t7\t7\t7\n",
        "Uid:\t7\t7\t0\t7\n",
        "",
    ] {
        assert!(!only_user(status, 7), "{status:?}");
    }
}
