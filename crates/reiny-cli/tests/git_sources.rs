//! Git module sources: the launcher's child Git stays inside its own cache.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const REINY: &str = env!("CARGO_BIN_EXE_reiny");

const ROOT: &str =
    "version: 5\ndeployment: robot\nengine: zenoh\nproviders:\n  process: {bin_dir: bin}\n";

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// A command that does not inherit the repository of whatever runs the tests.
fn command(program: &str, cwd: &Path) -> Command {
    let mut command = Command::new(program);
    command.current_dir(cwd);
    for name in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
        command.env_remove(name);
    }
    command
}

fn output_text(output: &Output) -> String {
    format!(
        "status={:?}\nstdout={}\nstderr={}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = command("git", cwd)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.invalid"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        output_text(&output)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// A deployment under version control whose one module lives in a second repository.
struct Fixture {
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let fixture = Self { dir };
        let remote = fixture.remote();
        write(&remote, "main.yaml", "version: 5\nimpl: {bin: node}\n");
        git(&remote, &["init", "-q", "-b", "main"]);
        git(&remote, &["add", "."]);
        git(&remote, &["commit", "-qm", "one"]);
        fixture.source("../remote");
        let app = fixture.app();
        git(&app, &["init", "-q", "-b", "work"]);
        git(&app, &["add", "main.yaml"]);
        git(&app, &["commit", "-qm", "deployment"]);
        fixture
    }

    fn remote(&self) -> PathBuf {
        self.dir.path().join("remote")
    }

    fn app(&self) -> PathBuf {
        self.dir.path().join("app")
    }

    fn source(&self, url: &str) {
        write(
            &self.app(),
            "main.yaml",
            &format!("{ROOT}modules:\n  cam: {{source: {{git: \"{url}\", ref: main}}}}\n"),
        );
    }

    fn advance_remote(&self) {
        write(&self.remote(), "extra", "second");
        git(&self.remote(), &["add", "."]);
        git(&self.remote(), &["commit", "-qm", "two"]);
    }

    fn reiny(&self, args: &[&str]) -> Command {
        let mut command = command(REINY, &self.app());
        command.args(args);
        command
    }

    fn plan(&self) {
        let output = self.reiny(&["plan", "."]).output().unwrap();
        assert!(output.status.success(), "{}", output_text(&output));
    }

    /// The only directory in `.reiny/cache/git/<kind>`.
    fn cached(&self, kind: &str) -> PathBuf {
        let parent = self.app().join(".reiny/cache/git").join(kind);
        let entries: Vec<_> = std::fs::read_dir(&parent)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(entries.len(), 1, "{entries:?}");
        entries.into_iter().next().unwrap()
    }

    /// Everything of the deployment's own repository that a stray Git could move.
    fn user_state(&self) -> String {
        let app = self.app();
        format!(
            "HEAD={} branch={} refs={} index={} fetched={}",
            git(&app, &["--git-dir=.git", "rev-parse", "HEAD"]),
            std::fs::read_to_string(app.join(".git/HEAD"))
                .unwrap()
                .trim(),
            git(&app, &["--git-dir=.git", "for-each-ref"]),
            git(&app, &["--git-dir=.git", "ls-files", "--stage"]),
            app.join(".git/FETCH_HEAD").exists(),
        )
    }

    /// A `git` in front of the real one, running `script` first.
    fn shim(&self, script: &str) -> String {
        let shim = self.dir.path().join("shim");
        let path = std::env::var("PATH").unwrap();
        write(
            &shim,
            "git",
            &format!("#!/bin/sh\n{script}\nPATH='{path}' exec git \"$@\"\n"),
        );
        std::fs::set_permissions(shim.join("git"), std::fs::Permissions::from_mode(0o755)).unwrap();
        format!("{}:{path}", shim.display())
    }
}

#[test]
fn first_resolution_ignores_an_inherited_git_dir() {
    let fixture = Fixture::new();
    let before = fixture.user_state();
    let output = fixture
        .reiny(&["plan", "."])
        .env("GIT_DIR", fixture.app().join(".git"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
    assert_eq!(before, fixture.user_state());
}

#[test]
fn update_under_an_inherited_git_dir_keeps_the_user_repository() {
    let fixture = Fixture::new();
    fixture.plan();
    fixture.advance_remote();
    let before = fixture.user_state();
    let output = fixture
        .reiny(&["update", "."])
        .env("GIT_DIR", fixture.app().join(".git"))
        .output()
        .unwrap();
    assert_eq!(before, fixture.user_state(), "{}", output_text(&output));
    assert!(output.status.success(), "{}", output_text(&output));
}

/// Compared with the installed Git, so a variable it adds later shows up here.
#[test]
fn no_repository_variable_reaches_git() {
    let fixture = Fixture::new();
    let names = git(&fixture.app(), &["rev-parse", "--local-env-vars"]);
    // Git itself hands these two to other repositories: they carry configuration,
    // which is how CI injects credentials and URL rewrites.
    let names: Vec<_> = names
        .lines()
        .filter(|name| !["GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT"].contains(name))
        .collect();
    assert!(names.contains(&"GIT_DIR"), "{names:?}");
    let seen = fixture.dir.path().join("seen");
    let path = fixture.shim(&format!("env >> '{}'", seen.display()));
    let mut command = fixture.reiny(&["plan", "."]);
    command.env("PATH", path);
    for name in &names {
        command.env(name, "/nonexistent-reiny-test");
    }
    let output = command.output().unwrap();
    let seen = std::fs::read_to_string(seen).unwrap();
    let leaked: Vec<_> = names
        .iter()
        .filter(|name| {
            seen.lines()
                .any(|line| line.split_once('=').is_some_and(|(key, _)| key == **name))
        })
        .collect();
    assert!(leaked.is_empty(), "leaked: {leaked:?}");
    assert!(output.status.success(), "{}", output_text(&output));
}

#[test]
fn configuration_from_the_environment_still_reaches_git() {
    let fixture = Fixture::new();
    fixture.source("https://example.invalid/module.git");
    let output = fixture
        .reiny(&["plan", "."])
        .env("GIT_CONFIG_COUNT", "1")
        .env(
            "GIT_CONFIG_KEY_0",
            format!("url.{}.insteadOf", fixture.remote().display()),
        )
        .env("GIT_CONFIG_VALUE_0", "https://example.invalid/module.git")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
}

/// SIGKILL (power loss, OOM killer) while Git initialises the cache.
#[test]
fn a_kill_during_cache_initialisation_is_recovered() {
    let fixture = Fixture::new();
    let path =
        fixture.shim("for a in \"$@\"; do [ \"$a\" = init ] && { kill -9 $PPID; exit 1; }; done");
    let killed = fixture
        .reiny(&["plan", "."])
        .env("PATH", path)
        .output()
        .unwrap();
    assert_eq!(killed.status.code(), None, "{}", output_text(&killed));
    let before = fixture.user_state();
    fixture.plan();
    assert_eq!(before, fixture.user_state());
}

/// What a killed older launcher left behind: Git used to find the deployment's
/// repository from there and fetch into it.
#[test]
fn an_empty_cache_repository_is_rebuilt_without_touching_the_user_repository() {
    let fixture = Fixture::new();
    fixture.plan();
    let repo = fixture.cached("repos");
    std::fs::remove_dir_all(&repo).unwrap();
    std::fs::create_dir(&repo).unwrap();
    std::fs::remove_dir_all(fixture.cached("checkouts")).unwrap();
    let before = fixture.user_state();
    let output = fixture.reiny(&["plan", "."]).output().unwrap();
    assert_eq!(before, fixture.user_state());
    assert!(output.status.success(), "{}", output_text(&output));
}

#[test]
fn a_cache_repository_with_a_truncated_head_is_rebuilt() {
    let fixture = Fixture::new();
    fixture.plan();
    std::fs::write(fixture.cached("repos").join("HEAD"), "").unwrap();
    std::fs::remove_dir_all(fixture.cached("checkouts")).unwrap();
    fixture.plan();
}

/// Loose objects are not synced by default: a power cut can leave them empty.
#[test]
fn a_cache_repository_with_emptied_objects_is_rebuilt() {
    let fixture = Fixture::new();
    fixture.plan();
    let objects = fixture.cached("repos").join("objects");
    // Git's background maintenance, which a fetch starts, keeps a lock file beside the object
    // directories. Put one there so that the walk below always meets a plain file.
    std::fs::write(objects.join("maintenance.lock"), "").unwrap();
    let mut emptied = 0;
    for directory in std::fs::read_dir(objects).unwrap() {
        let directory = directory.unwrap();
        if !directory.file_type().unwrap().is_dir() {
            continue;
        }
        for file in std::fs::read_dir(directory.path()).unwrap() {
            let file = file.unwrap().path();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
            std::fs::write(file, "").unwrap();
            emptied += 1;
        }
    }
    assert!(emptied > 0, "the fixture expects loose objects");
    std::fs::remove_dir_all(fixture.cached("checkouts")).unwrap();
    fixture.plan();
}

/// An unreachable remote must not cost the cache, damaged or not.
#[test]
fn a_failed_fetch_keeps_the_cache() {
    let fixture = Fixture::new();
    fixture.plan();
    let marker = fixture.cached("repos").join("marker");
    std::fs::write(&marker, "kept").unwrap();
    std::fs::rename(fixture.remote(), fixture.dir.path().join("offline")).unwrap();
    fixture.source(fixture.remote().to_str().unwrap());
    // A local URL has to exist to be resolved, so put an empty directory there.
    std::fs::create_dir(fixture.remote()).unwrap();
    let output = fixture.reiny(&["update", "."]).output().unwrap();
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(marker.is_file(), "{}", output_text(&output));
}

/// The lock file is written before `update` reports: a report that is lost has to say so.
#[cfg(target_os = "linux")]
#[test]
fn an_update_that_cannot_be_reported_says_that_the_lock_file_is_written() {
    let fixture = Fixture::new();
    fixture.plan();
    let full = std::fs::OpenOptions::new().write(true).open("/dev/full");
    let mut update = fixture.reiny(&["update", "."]);
    let output = update.stdout(full.unwrap()).output().unwrap();
    let said = output_text(&output);
    assert_eq!(output.status.code(), Some(1), "{said}");
    assert!(
        said.contains("lock file of the Git modules has been written"),
        "{said}"
    );
}

/// Rebuilding needs the remote; without it the damaged cache is still there afterwards.
#[test]
fn a_damaged_cache_survives_an_unreachable_remote() {
    let fixture = Fixture::new();
    fixture.plan();
    let repo = fixture.cached("repos");
    std::fs::write(repo.join("marker"), "kept").unwrap();
    std::fs::write(repo.join("HEAD"), "").unwrap();
    std::fs::rename(fixture.remote(), fixture.dir.path().join("offline")).unwrap();
    std::fs::create_dir(fixture.remote()).unwrap();
    let output = fixture.reiny(&["update", "."]).output().unwrap();
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(repo.join("marker").is_file(), "{}", output_text(&output));
}

#[test]
fn a_checkout_with_a_broken_repository_is_materialised_again() {
    let fixture = Fixture::new();
    fixture.plan();
    let head = fixture.cached("checkouts").join(".git/HEAD");
    std::fs::write(&head, "").unwrap();
    fixture.plan();
    assert_ne!(std::fs::read_to_string(head).unwrap(), "");
}

impl Fixture {
    /// The deployment `name` in `file`, with one instance of the remote per `(module, path)`.
    fn deployment(&self, file: &str, name: &str, modules: &[(&str, &str)]) {
        let mut text = format!(
            "version: 5\ndeployment: {name}\nengine: zenoh\nproviders:\n  process: {{bin_dir: bin}}\nmodules:\n"
        );
        for (module, path) in modules {
            std::fmt::Write::write_fmt(
                &mut text,
                format_args!(
                    "  {module}: {{source: {{git: ../remote, ref: main, path: {path}}}}}\n"
                ),
            )
            .unwrap();
        }
        write(&self.app(), file, &text);
    }

    fn head(&self) -> String {
        git(&self.remote(), &["rev-parse", "HEAD"])
    }

    /// The remote's first commit, which has a second module directory `sub`, and a later one.
    fn two_commits() -> (Self, String, String) {
        let fixture = Self::new();
        write(
            &fixture.remote(),
            "sub/main.yaml",
            "version: 5\nimpl: {bin: node}\n",
        );
        fixture.advance_remote();
        let first = fixture.head();
        fixture.deployment("main.yaml", "robot", &[("cam", ".")]);
        fixture.plan();
        write(&fixture.remote(), "extra", "third");
        git(&fixture.remote(), &["add", "."]);
        git(&fixture.remote(), &["commit", "-qm", "three"]);
        let second = fixture.head();
        (fixture, first, second)
    }

    fn lock(&self) -> String {
        std::fs::read_to_string(self.app().join("lock.yaml")).unwrap()
    }

    /// Namespace to pinned commit.
    fn lock_commits(&self) -> std::collections::BTreeMap<String, String> {
        let lock: serde_yaml::Value = serde_yaml::from_str(&self.lock()).unwrap();
        lock["modules"]
            .as_mapping()
            .unwrap()
            .iter()
            .map(|(name, record)| {
                (
                    name.as_str().unwrap().to_owned(),
                    record["commit"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    /// Add a record to the lock that pins `commit`, as an older launcher could.
    fn add_record(&self, namespace: &str, commit: &str) {
        let mut lock: serde_yaml::Value = serde_yaml::from_str(&self.lock()).unwrap();
        let modules = lock["modules"].as_mapping_mut().unwrap();
        let mut record = modules.values().next().unwrap().clone();
        record["commit"] = commit.into();
        modules.insert(namespace.into(), record);
        write(
            &self.app(),
            "lock.yaml",
            &serde_yaml::to_string(&lock).unwrap(),
        );
    }

    fn refused(&self, command: &str, names: &[&str]) {
        let before = self.lock();
        let output = self.reiny(&[command, "."]).output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{}", output_text(&output));
        for name in names.iter().chain(&["reiny update"]) {
            assert!(stderr.contains(name), "{name}: {}", output_text(&output));
        }
        assert_eq!(self.lock(), before, "{command} rewrote the lock");
    }
}

#[test]
fn a_new_instance_takes_the_commit_already_pinned_for_its_url_and_ref() {
    let (fixture, first, _) = Fixture::two_commits();
    // Visited before and after the pinned instance.
    fixture.deployment(
        "main.yaml",
        "robot",
        &[("arm", "."), ("cam", "."), ("lidar", "sub")],
    );
    fixture.plan();
    let commits = fixture.lock_commits();
    assert!(
        commits.values().all(|commit| *commit == first),
        "{commits:?}"
    );
    assert_eq!(commits.len(), 3);
}

#[test]
fn a_renamed_instance_keeps_the_commit() {
    let (fixture, first, _) = Fixture::two_commits();
    fixture.deployment("main.yaml", "robot", &[("camera", ".")]);
    fixture.plan();
    assert_eq!(fixture.lock_commits()["robot/camera"], first);
}

#[test]
fn a_changed_module_path_keeps_the_commit() {
    let (fixture, first, _) = Fixture::two_commits();
    fixture.deployment("main.yaml", "robot", &[("cam", "sub")]);
    fixture.plan();
    assert_eq!(fixture.lock_commits()["robot/cam"], first);
}

#[test]
fn instances_pinned_at_different_commits_are_refused() {
    let (fixture, first, second) = Fixture::two_commits();
    fixture.add_record("robot/lidar", &second);
    fixture.deployment("main.yaml", "robot", &[("cam", "."), ("lidar", ".")]);
    for command in ["plan", "run"] {
        fixture.refused(command, &["robot/cam", "robot/lidar", &first, &second]);
    }
}

#[test]
fn a_new_instance_beside_disagreeing_records_is_refused() {
    let (fixture, first, second) = Fixture::two_commits();
    fixture.add_record("robot/removed", &second);
    // The new instance is visited after the pinned one, then before it.
    for new in ["lidar", "arm"] {
        fixture.deployment("main.yaml", "robot", &[("cam", "."), (new, ".")]);
        fixture.refused("plan", &["robot/cam", "robot/removed", &first, &second]);
    }
}

/// A leftover record of a removed module must not stop a deployment that is consistent.
#[test]
fn a_leftover_record_does_not_block_consistent_instances() {
    let (fixture, first, second) = Fixture::two_commits();
    fixture.add_record("robot/removed", &second);
    fixture.plan();
    assert_eq!(fixture.lock_commits()["robot/cam"], first);
}

#[test]
fn update_moves_every_record_of_the_url_and_ref_together() {
    let (fixture, _, second) = Fixture::two_commits();
    fixture.add_record("robot/removed", &second);
    let first = fixture.lock_commits()["robot/cam"].clone();
    fixture.add_record("robot/lidar", &first);
    fixture.deployment("main.yaml", "robot", &[("cam", "."), ("lidar", ".")]);
    write(&fixture.remote(), "extra", "fourth");
    git(&fixture.remote(), &["add", "."]);
    git(&fixture.remote(), &["commit", "-qm", "four"]);
    let output = fixture.reiny(&["update", "."]).output().unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
    let commits = fixture.lock_commits();
    assert_eq!(commits.len(), 3);
    assert!(
        commits.values().all(|commit| *commit == fixture.head()),
        "{commits:?}"
    );
    fixture.plan();
}

/// Deployments sharing a directory, and so a lock, keep their own pins.
#[test]
fn another_deployment_in_the_same_lock_is_independent() {
    let (fixture, first, second) = Fixture::two_commits();
    fixture.deployment("sim.yaml", "sim", &[("cam", ".")]);
    let plan = fixture.reiny(&["plan", "sim.yaml"]).output().unwrap();
    assert!(plan.status.success(), "{}", output_text(&plan));
    assert_eq!(fixture.lock_commits()["sim/cam"], second);
    write(&fixture.remote(), "extra", "fourth");
    git(&fixture.remote(), &["add", "."]);
    git(&fixture.remote(), &["commit", "-qm", "four"]);
    let update = fixture.reiny(&["update", "sim.yaml"]).output().unwrap();
    assert!(update.status.success(), "{}", output_text(&update));
    let commits = fixture.lock_commits();
    assert_eq!(commits["robot/cam"], first);
    assert_eq!(commits["sim/cam"], fixture.head());
    fixture.plan();
}

/// A repository that could not be created is not a damaged one.
#[test]
fn a_failed_cache_initialisation_reports_why() {
    let fixture = Fixture::new();
    let path = fixture.shim(
        "case \"$*\" in *\" init --bare \"*) echo 'fatal: No space left on device' >&2; exit 128 ;; esac",
    );
    let output = fixture
        .reiny(&["plan", "."])
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("No space left on device"),
        "{}",
        output_text(&output)
    );
}

/// Giving a module's name to another repository must not lose the pin its old record
/// held for the instances that stay on the first one.
#[test]
fn a_name_reused_for_another_repository_keeps_the_old_pin_for_the_others() {
    let (fixture, first, _) = Fixture::two_commits();
    let other = fixture.dir.path().join("other");
    write(&other, "main.yaml", "version: 5\nimpl: {bin: node}\n");
    git(&other, &["init", "-q", "-b", "main"]);
    git(&other, &["add", "."]);
    git(&other, &["commit", "-qm", "one"]);
    // `cam` is visited before `lidar` and replaces its record first.
    write(
        &fixture.app(),
        "main.yaml",
        &format!(
            "{ROOT}modules:\n  cam: {{source: {{git: ../other, ref: main}}}}\n  lidar: {{source: {{git: ../remote, ref: main}}}}\n"
        ),
    );
    fixture.plan();
    assert_eq!(fixture.lock_commits()["robot/lidar"], first);
}

/// A module added to a monorepo after the pinned commit: the pin stays, and the
/// error says which commit is pinned and how to move it.
#[test]
fn a_path_younger_than_the_pin_names_the_commit_and_the_way_out() {
    let fixture = Fixture::new();
    fixture.plan();
    let pinned = fixture.head();
    write(
        &fixture.remote(),
        "sub/main.yaml",
        "version: 5\nimpl: {bin: node}\n",
    );
    fixture.advance_remote();
    fixture.deployment("main.yaml", "robot", &[("cam", "."), ("lidar", "sub")]);
    let manifest = fixture.app().join("main.yaml").canonicalize().unwrap();
    let command = format!("reiny update {}", manifest.display());
    let before = fixture.lock();
    let output = fixture.reiny(&["plan", "."]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{}", output_text(&output));
    for part in ["'sub'", &pinned, &command] {
        assert!(stderr.contains(part), "{part}: {}", output_text(&output));
    }
    assert_eq!(fixture.lock(), before);
    let output = fixture.reiny(&["update", "."]).output().unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
    fixture.plan();
}

/// Without a pin, moving the lock cannot help, so the error does not suggest it.
#[test]
fn a_path_missing_from_a_fresh_fetch_does_not_suggest_update() {
    let fixture = Fixture::new();
    fixture.deployment("main.yaml", "robot", &[("cam", "nowhere")]);
    let output = fixture.reiny(&["plan", "."]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(
        stderr.contains("'nowhere'") && !stderr.contains("reiny update"),
        "{}",
        output_text(&output)
    );
    // The same while moving the pin that is already at the newest commit.
    fixture.deployment("main.yaml", "robot", &[("cam", ".")]);
    fixture.plan();
    fixture.deployment("main.yaml", "robot", &[("cam", "nowhere")]);
    let output = fixture.reiny(&["update", "."]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(
        stderr.contains("'nowhere'") && !stderr.contains("reiny update"),
        "{}",
        output_text(&output)
    );
}

/// The command in the message has to reach this deployment, not `main.yaml`.
#[test]
fn the_update_command_of_a_disagreement_names_the_manifest() {
    let (fixture, _, second) = Fixture::two_commits();
    fixture.add_record("robot/lidar", &second);
    fixture.deployment("sim.yaml", "robot", &[("cam", "."), ("lidar", ".")]);
    let manifest = fixture.app().join("sim.yaml").canonicalize().unwrap();
    let command = format!("`reiny update {}`", manifest.display());
    let output = fixture.reiny(&["plan", "sim.yaml"]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{}", output_text(&output));
    assert!(
        stderr.contains(&command),
        "{command}: {}",
        output_text(&output)
    );
    let manifest = manifest.to_str().unwrap();
    let output = fixture.reiny(&["update", manifest]).output().unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
}

/// A fetched repository may name another one by an https URL only. Git rewrites it here to
/// a repository on this machine.
#[test]
fn a_git_source_inside_a_git_source_is_loaded() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let (inner, outer, root) = (
        dir.path().join("inner"),
        dir.path().join("outer"),
        dir.path().join("root"),
    );
    write(&inner, "main.yaml", "version: 5\nimpl: {bin: a}\n");
    write(
        &outer,
        "main.yaml",
        "version: 5\nmodules: {deep: {source: {git: \"https://example.invalid/inner\", ref: main}}}\n",
    );
    for repository in [&inner, &outer] {
        git(
            repository,
            &["init", "-q", "--initial-branch=main", "--template="],
        );
        git(repository, &["add", "-A"]);
        git(repository, &["commit", "-q", "-m", "fixture"]);
    }
    write(
        &root,
        "main.yaml",
        &format!(
            "version: 5\ndeployment: d\nengine: zenoh\nproviders: {{p: {{cargo: {{}}}}}}\n\
             modules: {{out: {{source: {{git: \"{}\", ref: main}}}}}}\n",
            outer.display()
        ),
    );

    let output = command(REINY, &root)
        .args(["plan", ".", "--json"])
        .env("GIT_CONFIG_COUNT", "1")
        .env(
            "GIT_CONFIG_KEY_0",
            format!("url.file://{}.insteadOf", inner.display()),
        )
        .env("GIT_CONFIG_VALUE_0", "https://example.invalid/inner")
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", output_text(&output));
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("\"namespace\": \"d/out/deep\""),
        "{}",
        output_text(&output)
    );
    let lock = std::fs::read_to_string(root.join("lock.yaml")).unwrap();
    assert!(lock.contains("https://example.invalid/inner"), "{lock}");
}

/// A workspace at `directory` with a leaf for two binaries of two packages. Each build
/// script records what it was told to stay inside.
fn leaf_workspace(directory: &Path, prefix: &str) {
    write(
        directory,
        "Cargo.toml",
        "[workspace]\nmembers = [\"one\", \"two\"]\ndefault-members = [\"one\"]\n\
         resolver = \"2\"\n",
    );
    write(
        directory,
        "main.yaml",
        &format!("version: 5\nimpl: {{bin: {prefix}-one, companions: [{prefix}-two]}}\n"),
    );
    for name in ["one", "two"] {
        let package = directory.join(name);
        write(
            &package,
            "Cargo.toml",
            &format!(
                "[package]\nname = \"{prefix}-{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n"
            ),
        );
        write(&package, "src/main.rs", "fn main() {}\n");
        write(
            &package,
            "build.rs",
            "fn main() {\n    let told = std::env::var(\"REINY_SOURCE_ROOT\");\n    \
             let file = std::path::Path::new(env!(\"CARGO_MANIFEST_DIR\")).join(\"../told\");\n    \
             std::fs::write(file, told.unwrap_or_else(|_| \"nothing\".into())).unwrap();\n    \
             let file = std::path::Path::new(env!(\"CARGO_MANIFEST_DIR\")).join(\"../profile\");\n    \
             std::fs::write(file, std::env::var(\"PROFILE\").unwrap()).unwrap();\n}\n",
        );
    }
    // Version 5 builds with `--locked`.
    let locked = command(env!("CARGO"), directory)
        .args(["generate-lockfile", "--offline"])
        .output()
        .unwrap();
    assert!(locked.status.success(), "{}", output_text(&locked));
}

/// Cargo finds the binaries of a leaf, and only a build from a fetched checkout is told to
/// stay inside one, whatever the caller's environment says.
#[test]
fn preparing_version_5_builds_each_leaf_within_its_own_bounds() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let (remote, root) = (dir.path().join("remote"), dir.path().join("root"));
    leaf_workspace(&remote, "far");
    git(
        &remote,
        &["init", "-q", "--initial-branch=main", "--template="],
    );
    git(&remote, &["add", "-A"]);
    git(&remote, &["commit", "-q", "-m", "fixture"]);
    leaf_workspace(&root.join("near"), "near");
    write(
        &root,
        "main.yaml",
        &format!(
            "version: 5\ndeployment: d\nengine: zenoh\nproviders: {{p: {{cargo: {{profile: dev}}}}}}\n\
             modules: {{near: {{source: near}}, far: {{source: {{git: \"{}\", ref: main}}}}}}\n",
            remote.display()
        ),
    );

    let output = command(REINY, &root)
        .args(["prepare", ".", "--out", "plan.json"])
        .env("REINY_SOURCE_ROOT", "/inherited")
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", output_text(&output));
    let told = |directory: &Path| std::fs::read_to_string(directory.join("told")).unwrap();
    assert_eq!(told(&root.join("near")), "nothing");
    let checkouts = root.join(".reiny/cache/git/checkouts");
    let checkout = std::fs::read_dir(checkouts)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap();
    assert_eq!(
        Path::new(&told(&checkout)),
        checkout.canonicalize().unwrap()
    );
    let plan = std::fs::read_to_string(root.join("plan.json")).unwrap();
    for bin in ["near-one", "near-two", "far-one", "far-two"] {
        assert!(plan.contains(bin), "{bin}: {plan}");
    }

    // `build` does the same, and `--release` reaches the `cargo` provider.
    let profile = || std::fs::read_to_string(root.join("near/profile")).unwrap();
    assert_eq!(profile(), "debug");
    let output = command(REINY, &root)
        .args(["build", "--release"])
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
    assert_eq!(profile(), "release");
}

/// The same for a build whose package lies in a cache below a Cargo workspace. Elsewhere
/// A host whose binary is in no default member of its workspace is built as well.
#[test]
fn preparing_version_5_builds_a_host_outside_the_default_members() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    leaf_workspace(dir.path(), "near");
    write(
        dir.path(),
        "main.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {cargo: {profile: dev}}}\n\
         hosts: {h: {bin: near-two}}\nmodules: {c: {source: c, host: h}}\n",
    );
    write(
        dir.path(),
        "c/main.yaml",
        "version: 5\nimpl: {component: c, revision: \"1\"}\n",
    );

    let output = command(REINY, dir.path())
        .args(["prepare", ".", "--out", "plan.json"])
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .unwrap();

    assert!(output.status.success(), "{}", output_text(&output));
}

/// Version 5 never writes a lock file: a package without one is not built.
#[test]
fn preparing_version_5_needs_the_lock_file() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    write(
        dir.path(),
        "Cargo.toml",
        "[package]\nname = \"unlocked\"\nversion = \"0.1.0\"\nedition = \"2024\"\n[workspace]\n",
    );
    write(dir.path(), "src/main.rs", "fn main() {}\n");
    write(
        dir.path(),
        "main.yaml",
        "version: 5\nimpl: {bin: unlocked}\n",
    );
    write(
        dir.path(),
        "deployment.yaml",
        "version: 5\ndeployment: d\nengine: zenoh\nproviders: {p: {cargo: {profile: dev}}}\n\
         modules: {a: {source: .}}\n",
    );

    let output = command(REINY, dir.path())
        .args(["prepare", ".", "--out", "plan.json"])
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .unwrap();

    assert!(!output.status.success());
    let said = output_text(&output);
    assert!(said.contains("--locked"), "{said}");
    // Cargo advises `--offline`, which does not help: we say what does.
    let ours = format!(
        "no or outdated Cargo.lock in {}: run `cargo fetch` there",
        dir.path().canonicalize().unwrap().display()
    );
    assert!(said.contains(&ours), "{said}");
    assert!(!dir.path().join("Cargo.lock").exists());
}

#[test]
fn an_abbreviated_commit_is_refused_with_the_reason() {
    let fixture = Fixture::new();
    let commit = git(&fixture.remote(), &["rev-parse", "HEAD"]);
    let source = |reference: &str| {
        write(
            &fixture.app(),
            "deployment.yaml",
            &format!(
                "{ROOT}modules:\n  cam: {{source: {{git: \"../remote\", ref: \"{reference}\"}}}}\n"
            ),
        );
    };
    source(&commit[..12]);
    let output = fixture
        .reiny(&["plan", "deployment.yaml"])
        .output()
        .unwrap();
    let text = output_text(&output);
    assert!(!output.status.success(), "{text}");
    assert!(!fixture.app().join("lock.yaml").exists(), "{text}");
    source(&commit);
    let full = fixture
        .reiny(&["plan", "deployment.yaml"])
        .output()
        .unwrap();
    assert!(full.status.success(), "{}", output_text(&full));
    assert!(
        text.contains("abbreviated commit") && text.contains("40"),
        "{text}"
    );
}

#[test]
fn a_branch_named_like_a_commit_still_resolves() {
    let fixture = Fixture::new();
    git(&fixture.remote(), &["branch", "cafe"]);
    let source = |reference: &str| {
        write(
            &fixture.app(),
            "deployment.yaml",
            &format!(
                "{ROOT}modules:\n  cam: {{source: {{git: \"../remote\", ref: {reference}}}}}\n"
            ),
        );
    };
    source("cafe");
    let found = fixture
        .reiny(&["plan", "deployment.yaml"])
        .output()
        .unwrap();
    assert!(found.status.success(), "{}", output_text(&found));
    source("nosuch");
    let missing = fixture
        .reiny(&["plan", "deployment.yaml"])
        .output()
        .unwrap();
    let text = output_text(&missing);
    assert!(
        !missing.status.success() && !text.contains("abbreviated"),
        "{text}"
    );
}

#[test]
fn git_preserves_the_users_ssh_command_and_appends_batch_mode() {
    let fixture = Fixture::new();
    write(
        &fixture.app(),
        "deployment.yaml",
        &format!(
            "{ROOT}modules:\n  cam: {{source: {{git: \"ssh://127.0.0.1/repo\", ref: main}}}}\n"
        ),
    );
    let shim = fixture.dir.path().join("ssh-bin");
    write(
        &shim,
        "ssh",
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SSH_ARGS\"\nexec git-upload-pack \"$LOCAL_REPO\"\n",
    );
    std::fs::set_permissions(shim.join("ssh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let args_file = fixture.dir.path().join("ssh-args");
    let mut command = fixture.reiny(&["plan", "deployment.yaml"]);
    command
        .env(
            "PATH",
            format!("{}:{}", shim.display(), std::env::var("PATH").unwrap()),
        )
        .env("GIT_SSH_COMMAND", "ssh -F 'user configuration'")
        .env("GIT_SSH_VARIANT", "ssh")
        .env("GIT_SSH", "unused-git-ssh")
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "core.sshCommand")
        .env("GIT_CONFIG_VALUE_0", "unused-core-ssh-command")
        .env("SSH_ARGS", &args_file)
        .env("LOCAL_REPO", fixture.remote());
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
    let args = std::fs::read_to_string(args_file).unwrap();
    assert!(
        args.starts_with("-F\nuser configuration\n-oBatchMode=yes\n"),
        "{args}"
    );
}
