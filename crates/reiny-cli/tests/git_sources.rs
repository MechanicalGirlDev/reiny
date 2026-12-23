//! Git module sources: the launcher's child Git stays inside its own cache.
#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const REINY: &str = env!("CARGO_BIN_EXE_reiny");

const ROOT: &str =
    "version: 3\ndeployment: robot\nproviders:\n  process: {type: process, bin_dir: bin}\n";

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
        write(
            &remote,
            "main.yaml",
            "version: 3\nrun: {provider: process, bin: node}\n",
        );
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
