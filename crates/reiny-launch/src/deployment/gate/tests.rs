#![allow(clippy::expect_used, clippy::panic)]
use std::process::Stdio;

use super::*;

fn gate(root: &std::path::Path) -> Gate {
    Gate::new([root.join("project"), root.join("shared")])
}

fn free(gate: &mut Gate, name: &str) -> Locks {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        match gate.ask(&[name.to_owned()], false) {
            Answer::Free(locks) => return locks,
            Answer::Wait => std::thread::sleep(Duration::from_millis(10)),
            Answer::Refused(refusal) => panic!("refused: {}", refusal.why),
        }
        assert!(Instant::now() < end, "no answer");
    }
}

fn refusal(gate: &mut Gate, name: &str) -> String {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        match gate.ask(&[name.to_owned()], false) {
            Answer::Free(_) => panic!("free"),
            Answer::Wait => std::thread::sleep(Duration::from_millis(10)),
            Answer::Refused(refusal) => return refusal.why,
        }
        assert!(Instant::now() < end, "no answer");
    }
}

/// The lock files that the process `pid` has open.
fn locks_of(pid: u32, root: &std::path::Path) -> Vec<String> {
    let mut found: Vec<_> = std::fs::read_dir(format!("/proc/{pid}/fd"))
        .expect("descriptors")
        .flatten()
        .filter_map(|file| std::fs::read_link(file.path()).ok())
        .filter(|to| to.starts_with(root) && to.extension().is_some_and(|end| end == "lock"))
        .filter_map(|to| {
            Some(
                to.file_stem()?
                    .to_string_lossy()
                    .split('-')
                    .next()?
                    .to_owned(),
            )
        })
        .collect();
    found.sort();
    found
}

fn sleeper() -> Command {
    let mut command = Command::new("sleep");
    command.arg("30").stdout(Stdio::null());
    command
}

#[test]
fn only_the_child_it_is_meant_for_inherits_a_lock() {
    let root = tempfile::tempdir().expect("root");
    let root = root.path();
    std::thread::scope(|scope| {
        for worker in 0..8 {
            scope.spawn(move || {
                let mut gate = gate(root);
                let name = format!("module{worker}");
                for _ in 0..15 {
                    let locks = free(&mut gate, &name);
                    let mut command = sleeper();
                    locks.hand_to(&name, &mut command);
                    let mut child = command.spawn().expect("child");
                    // What another thread starts meanwhile is for nobody's lock.
                    let mut other = sleeper().spawn().expect("other");
                    drop(locks);
                    let own = locks_of(child.id(), root);
                    let others = locks_of(other.id(), root);
                    child.kill().expect("kill");
                    other.kill().expect("kill");
                    child.wait().expect("child");
                    other.wait().expect("other");
                    assert_eq!(own, [name.clone(), name.clone()]);
                    assert_eq!(others, Vec::<String>::new());
                }
            });
        }
    });
}

#[test]
fn the_owner_holds_nothing_after_a_spawn_nor_after_one_that_failed() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    for program in ["true", "/nonexistent/program"] {
        let locks = free(&mut gate, "drive");
        let mut command = Command::new(program);
        locks.hand_to("drive", &mut command);
        let child = command.spawn();
        drop(locks);
        if let Ok(mut child) = child {
            child.wait().expect("child");
        }
        let held = locks_of(
            std::process::id(),
            &root.path().canonicalize().expect("root"),
        );
        assert!(held.is_empty(), "{program}: {held:?}");
        drop(free(&mut gate, "drive"));
    }
}

#[test]
fn a_lock_that_stays_is_waited_for_and_then_refused() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    gate.limit = Duration::from_millis(500);
    let held = free(&mut gate, "drive");

    let asked = Instant::now();
    let why = refusal(&mut gate, "drive");

    assert!(asked.elapsed() >= gate.limit, "{why}");
    assert!(why.contains("still holds"), "{why}");
    assert!(!why.contains("reiny stop"), "{why}");
    drop(held);
    gate.limit = LIMIT;
    drop(free(&mut gate, "drive"));
}

#[test]
fn a_lock_that_is_let_go_within_the_limit_is_taken() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    let held = free(&mut gate, "drive");
    assert!(matches!(
        gate.ask(&["drive".to_owned()], false),
        Answer::Wait
    ));
    drop(held);
    drop(free(&mut gate, "drive"));
}

#[test]
fn the_look_at_everything_finds_what_no_longer_has_a_name_in_the_plan() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    gate.limit = Duration::from_millis(300);
    let held = free(&mut gate, "renamed");
    let end = Instant::now() + Duration::from_secs(20);
    let why = loop {
        match gate.ask(&[], true) {
            Answer::Free(_) => panic!("free"),
            Answer::Wait => std::thread::sleep(Duration::from_millis(10)),
            Answer::Refused(refusal) => break refusal.why,
        }
        assert!(Instant::now() < end, "no answer");
    };
    assert!(why.contains("renamed"), "{why}");
    drop(held);
}

#[test]
fn a_file_that_cannot_be_opened_is_not_taken_for_free() {
    let root = tempfile::tempdir().expect("root");
    std::fs::write(root.path().join("shared"), "not a directory").expect("file");
    let mut gate = gate(root.path());
    gate.limit = Duration::from_millis(200);

    let why = refusal(&mut gate, "drive");

    assert!(why.contains("cannot tell"), "{why}");
}

/// A disk that does not answer: opening a FIFO for reading and writing does not hang, so
/// the check is made to hang by one whose answer never comes.
#[test]
fn a_check_that_never_answers_is_given_up() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    gate.limit = Duration::from_millis(100);
    let (sender, answer) = std::sync::mpsc::channel();
    gate.asked.insert(
        (vec!["drive".to_owned()], false),
        Asked {
            answer,
            until: Instant::now() + Duration::from_millis(300),
            cancel: Arc::default(),
        },
    );
    let asked = Instant::now();
    assert!(matches!(
        gate.ask(&["drive".to_owned()], false),
        Answer::Wait
    ));
    assert!(
        asked.elapsed() < Duration::from_millis(100),
        "the loop waits"
    );

    let why = refusal(&mut gate, "drive");

    assert!(why.contains("does not answer"), "{why}");
    drop(sender);
}

/// Where the `stat` of a record begins.
fn third_line(record: &str) -> usize {
    record.match_indices('\n').nth(2).expect("header").0 + 1
}

#[test]
fn a_group_whose_number_was_given_to_another_process_is_not_waited_for() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    gate.limit = Duration::from_secs(5);
    let locks = free(&mut gate, "drive");
    let mut command = sleeper();
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    locks.hand_to("drive", &mut command);
    let mut child = command.spawn().expect("child");
    drop(locks);
    let files: Vec<_> = ["project", "shared"]
        .into_iter()
        .flat_map(|directory| {
            std::fs::read_dir(root.path().join(directory))
                .expect("files")
                .flatten()
                .map(|entry| entry.path())
        })
        .collect();
    let recorded: Vec<_> = files
        .iter()
        .map(|file| std::fs::read_to_string(file).expect("record"))
        .collect();
    child.kill().expect("kill");
    child.wait().expect("child");

    // Start times count in ticks of 10 ms.
    std::thread::sleep(Duration::from_millis(50));
    // The number of the group now belongs to a process that started at another time.
    let mut newcomer = sleeper();
    std::os::unix::process::CommandExt::process_group(&mut newcomer, 0);
    let mut newcomer = newcomer.spawn().expect("newcomer");
    for (file, record) in files.iter().zip(&recorded) {
        let (header, stat) = record.split_at(third_line(record));
        let (_, rest) = stat.split_once(' ').expect("pid");
        std::fs::write(file, format!("{header}{} {rest}", newcomer.id())).expect("record");
    }
    gate.limit = LIMIT;
    drop(free(&mut gate, "drive"));
    gate.limit = Duration::from_secs(5);

    // With its own start time it is what was recorded, and it is found by its group.
    let now = std::fs::read_to_string(format!("/proc/{}/stat", newcomer.id())).expect("stat");
    for (file, record) in files.iter().zip(&recorded) {
        let header = &record[..third_line(record)];
        std::fs::write(file, format!("{header}{now}")).expect("record");
    }
    let why = refusal(&mut gate, "drive");
    assert!(why.contains(&format!("pid {} ", newcomer.id())), "{why}");
    newcomer.kill().expect("kill");
    newcomer.wait().expect("newcomer");
    drop(free(&mut gate, "drive"));
}

#[test]
fn a_disk_that_does_not_answer_holds_the_loop_up_once_however_many_ask() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    gate.hang = true;

    let asked = Instant::now();
    for module in 0..24 {
        assert!(matches!(
            gate.ask(&[format!("module{module}")], false),
            Answer::Wait
        ));
    }

    assert!(asked.elapsed() < FIRST * 3, "{:?}", asked.elapsed());
}

/// A child that another thread starts has a copy of every descriptor until its `exec`; a
/// refusal must not send the user after it.
#[test]
fn a_child_that_has_not_yet_run_its_program_is_not_named_as_a_holder() {
    use std::os::unix::process::CommandExt as _;

    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    let held = free(&mut gate, "drive");
    let starting = std::thread::spawn(|| {
        let mut command = sleeper();
        // SAFETY: `sleep` is async-signal-safe.
        unsafe {
            command.pre_exec(|| {
                libc::sleep(2);
                Ok(())
            });
        }
        let mut child = command.spawn().expect("child");
        child.kill().expect("kill");
        child.wait().expect("child");
    });
    std::thread::sleep(Duration::from_millis(500));
    gate.limit = Duration::from_millis(200);

    let why = refusal(&mut gate, "drive");

    assert!(why.contains("still holds"), "{why}");
    starting.join().expect("starting");
    drop(held);
}

/// What a lock file holds for the process `pid`, as of this boot and pid namespace.
fn record_of(pid: u32) -> (String, String, String) {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").expect("boot");
    let namespace = std::fs::read_link("/proc/self/ns/pid").expect("namespace");
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).expect("stat");
    (
        boot.trim().to_owned(),
        namespace.display().to_string(),
        stat,
    )
}

/// The files of `name`, which exist after a first look.
fn files_of(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    ["project", "shared"]
        .into_iter()
        .flat_map(|directory| {
            std::fs::read_dir(root.join(directory))
                .expect("files")
                .flatten()
                .map(|entry| entry.path())
        })
        .collect()
}

#[test]
fn a_record_of_another_boot_or_pid_namespace_says_nothing() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    drop(free(&mut gate, "drive"));
    let mut command = sleeper();
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    let mut member = command.spawn().expect("member");
    let (boot, namespace, stat) = record_of(member.id());
    let write = |boot: &str, namespace: &str| {
        for file in files_of(root.path()) {
            let record = format!("reiny-gate 1\n{boot}\n{namespace}\n{stat}");
            std::fs::write(file, record).expect("record");
        }
    };
    gate.limit = Duration::from_secs(5);
    write(&boot, &namespace);
    let why = refusal(&mut gate, "drive");
    assert!(why.contains(&format!("pid {} ", member.id())), "{why}");

    gate.limit = LIMIT;
    for (boot, namespace) in [
        ("another-boot", namespace.as_str()),
        (boot.as_str(), "pid:[1]"),
    ] {
        write(boot, namespace);
        drop(free(&mut gate, "drive"));
    }
    member.kill().expect("kill");
    member.wait().expect("member");
}

#[test]
fn a_zombie_in_the_group_is_not_waited_for() {
    let root = tempfile::tempdir().expect("root");
    let mut gate = gate(root.path());
    drop(free(&mut gate, "drive"));
    let mut command = sleeper();
    std::os::unix::process::CommandExt::process_group(&mut command, 0);
    let mut leader = command.spawn().expect("leader");
    let (boot, namespace, stat) = record_of(leader.id());
    // A member of the group that has ended and that nothing has reaped yet.
    let mut command = Command::new("true");
    let group = i32::try_from(leader.id()).expect("group");
    std::os::unix::process::CommandExt::process_group(&mut command, group);
    let mut zombie = command.spawn().expect("zombie");
    leader.kill().expect("kill");
    leader.wait().expect("leader");
    let end = Instant::now() + Duration::from_secs(10);
    while !std::fs::read_to_string(format!("/proc/{}/stat", zombie.id()))
        .expect("stat")
        .contains(") Z ")
    {
        assert!(Instant::now() < end, "no zombie");
        std::thread::sleep(Duration::from_millis(5));
    }
    for file in files_of(root.path()) {
        let record = format!("reiny-gate 1\n{boot}\n{namespace}\n{stat}");
        std::fs::write(file, record).expect("record");
    }

    drop(free(&mut gate, "drive"));
    zombie.wait().expect("zombie");
}
