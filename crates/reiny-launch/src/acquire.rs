//! Pinned Git module acquisition. Fetching never runs a module's build commands.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::file_lock::FileLock;
use crate::progress::CancelToken;
use crate::runner::{self, Stream};

/// What `git rev-parse --local-env-vars` lists: variables that point Git at the
/// caller's repository, as a hook's `GIT_DIR` does. `GIT_CONFIG_PARAMETERS` and
/// `GIT_CONFIG_COUNT` stay, as Git keeps them for its own submodules: they carry
/// configuration such as credentials and URL rewrites.
const REPOSITORY_VARIABLES: [&str; 13] = [
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_DIR",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_WORK_TREE",
];

fn disagreement(
    update: &str,
    (url, reference): &(String, String),
    (first, first_commit): (&str, &str),
    (second, second_commit): (&str, &str),
) -> anyhow::Error {
    anyhow::anyhow!(
        "lock.yaml holds two commits for '{url}' at ref '{reference}': {first} uses \
         {first_commit} and {second} uses {second_commit}; run `{update}` to move \
         both to one commit"
    )
}

/// A Git repository and an exact reference containing a module.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GitSource {
    /// HTTPS, SSH, or local Git repository location.
    pub git: String,
    /// Branch, tag, or commit to pin on first resolution.
    #[serde(rename = "ref")]
    pub reference: String,
    /// Module directory inside the repository; defaults to the repository root.
    #[serde(default = "default_path")]
    pub path: PathBuf,
}

fn default_path() -> PathBuf {
    PathBuf::from(".")
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    url: String,
    #[serde(rename = "ref")]
    reference: String,
    path: PathBuf,
    commit: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Lock {
    version: u32,
    modules: BTreeMap<String, Record>,
}

/// The command that moves the pins of the deployment declared in `manifest`, as a
/// shell reads it: without a path, `reiny update` reads `main.yaml`.
fn update_command(manifest: Option<&Path>) -> String {
    let Some(manifest) = manifest else {
        return "reiny update".to_owned();
    };
    format!(
        "reiny update {}",
        shell_word(&manifest.display().to_string())
    )
}

/// `path` as one argument of a command that is printed to be pasted: on Unix, sh and
/// fish read it alike.
/// Shared with `reiny-cli`, not part of the API.
#[doc(hidden)]
#[must_use]
pub fn shell_word(path: &str) -> String {
    let plain = |c: char| {
        c.is_alphanumeric() || "/._-+".contains(c) || (cfg!(windows) && "\\:?".contains(c))
    };
    if !path.is_empty() && path.chars().all(plain) {
        path.to_owned()
    } else if cfg!(windows) {
        format!("\"{path}\"")
    } else {
        // fish reads `\` inside single quotes as an escape, so it stays outside, like `'`.
        let mut word = String::from("'");
        for c in path.chars() {
            if matches!(c, '\'' | '\\') {
                word.extend(['\'', '\\', c, '\'']);
            } else {
                word.push(c);
            }
        }
        word.push('\'');
        word
    }
}

/// A transaction holding the root lock until resolution is finished or dropped.
pub(crate) struct SourceResolver {
    root: PathBuf,
    cache: PathBuf,
    update: bool,
    lock: Option<FileLock>,
    records: BTreeMap<String, Record>,
    /// The lock as it was loaded. Pins are looked up here, since resolving an instance
    /// replaces its record, which may be the only one for another URL and ref.
    loaded: BTreeMap<String, Record>,
    /// The commit of each URL and ref in this load, and the instance that chose it.
    resolved: BTreeMap<(String, String), (String, String)>,
    /// First segment of the namespaces this transaction has resolved.
    deployment: String,
    failed: bool,
    cancel: CancelToken,
    /// The selected runtime manifest, for the command that errors suggest.
    pub(crate) manifest: Option<PathBuf>,
}

impl SourceResolver {
    /// Open a root lock transaction. An existing writer is reported as an error.
    ///
    /// # Errors
    /// Returns an error for an inaccessible root, busy lock, or invalid lockfile.
    pub(crate) fn open(root: &Path, update: bool) -> Result<Self> {
        Self::open_inner(root, update, &CancelToken::default(), false)
    }

    pub(crate) fn open_with(root: &Path, update: bool, cancel: &CancelToken) -> Result<Self> {
        Self::open_inner(root, update, cancel, true)
    }

    fn open_inner(root: &Path, update: bool, cancel: &CancelToken, wait: bool) -> Result<Self> {
        cancel.check()?;
        let root = root.canonicalize().context("canonicalize module root")?;
        let cache = root.join(".reiny/cache/git");
        fs::create_dir_all(&cache)?;
        let lock = if wait {
            FileLock::wait(&root.join(".reiny/source.lock"), cancel)?
        } else {
            let lock = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(root.join(".reiny/source.lock"))?;
            FileLock::new(lock).context("another source resolver holds the root lock")?
        };
        let lock_path = root.join("lock.yaml");
        let records = if lock_path.exists() {
            let text = fs::read(&lock_path)?;
            // As for manifests: a typed map would keep the last of two equal keys.
            let parsed: Lock = serde_yaml::from_slice::<serde_yaml::Value>(&text)
                .and_then(|_| serde_yaml::from_slice(&text))
                .with_context(|| format!("parse Git module lockfile {}", lock_path.display()))?;
            ensure!(
                parsed.version == 1,
                "unsupported Git lock version {}",
                parsed.version
            );
            for record in parsed.modules.values() {
                validate_url(&record.url)?;
                validate_path(&record.path)?;
                validate_commit(&record.commit)?;
            }
            parsed.modules
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            root,
            cache,
            update,
            lock: Some(lock),
            loaded: records.clone(),
            records,
            resolved: BTreeMap::new(),
            deployment: String::new(),
            failed: false,
            cancel: cancel.clone(),
            manifest: None,
        })
    }

    pub(crate) fn check_cancelled(&self) -> Result<()> {
        self.cancel.check().map_err(Into::into)
    }

    fn git(&self, cwd: &Path, args: &[&str]) -> Result<String> {
        git(cwd, args, &self.cancel)
    }

    /// Resolve a source under an invocation namespace without moving a locked pin, giving
    /// the root of the checkout that the module is in, then the module's directory.
    ///
    /// Relative repository locations are interpreted against `base`.
    ///
    /// # Errors
    /// Returns an error for an invalid source, failed Git operation, or path escape.
    /// Any failure prevents this transaction from writing its lockfile.
    pub(crate) fn resolve_in_checkout(
        &mut self,
        namespace: &str,
        base: &Path,
        source: &GitSource,
    ) -> Result<(PathBuf, PathBuf)> {
        let result = self.resolve_inner(namespace, base, source);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn resolve_inner(
        &mut self,
        namespace: &str,
        base: &Path,
        source: &GitSource,
    ) -> Result<(PathBuf, PathBuf)> {
        self.check_cancelled()?;
        ensure!(
            self.lock.is_some(),
            "source transaction has already finished"
        );
        ensure!(
            !namespace.is_empty(),
            "Git module namespace must not be empty"
        );
        validate_url(&source.git)?;
        validate_path(&source.path)?;
        ensure!(
            !source.reference.is_empty() && !source.reference.starts_with('-'),
            "Git ref must be nonempty and must not begin with '-'"
        );
        self.git(
            &self.root,
            &["check-ref-format", "--allow-onelevel", &source.reference],
        )
        .context("Git source must name one exact ref or commit")?;
        let url = repository_url(&source.git, base)?;
        let previous = self.records.get(namespace).filter(|record| {
            record.url == url && record.reference == source.reference && record.path == source.path
        });
        let own = previous.map(|record| record.commit.clone());
        let deployment = namespace.split('/').next().unwrap_or(namespace);
        deployment.clone_into(&mut self.deployment);
        let key = (url.clone(), source.reference.clone());
        // One URL and ref mean one commit for every instance of the deployment.
        // Looked up even when another instance has chosen already, so that a lock with
        // two commits is refused whatever order the instance names sort in.
        let held = match &own {
            _ if self.update => None,
            Some(own) => Some((namespace.to_owned(), own.clone())),
            None => self.pin_of(&key)?,
        };
        let pinned = match (self.resolved.get(&key), held) {
            (Some((other, chosen)), Some((holder, commit))) if *chosen != commit => {
                return Err(disagreement(
                    &update_command(self.manifest.as_deref()),
                    &key,
                    (other, chosen),
                    (&holder, &commit),
                ));
            }
            (Some((_, chosen)), _) => Some(chosen.clone()),
            (None, held) => held.map(|(_, commit)| commit),
        };
        let repo = self.cache.join("repos").join(hash(url.as_bytes()));
        let mut acquired = self.acquire(&repo, &url, &source.reference, pinned.as_deref());
        if acquired.is_err() && self.cancel.check().is_ok() && self.is_damaged(&repo) {
            acquired = self.rebuild(&repo, &url, &source.reference, pinned.as_deref());
        }
        let (commit, checkout) = acquired?;
        self.resolved
            .entry(key)
            .or_insert_with(|| (namespace.to_owned(), commit.clone()));
        let module = checkout
            .join(&source.path)
            .canonicalize()
            .with_context(|| self.missing_path(source, &url, &commit))?;
        ensure!(
            module.starts_with(&checkout),
            "Git module path escapes its checkout"
        );
        ensure!(module.is_dir(), "Git module path is not a directory");
        self.records.insert(
            namespace.to_owned(),
            Record {
                url,
                reference: source.reference.clone(),
                path: source.path.clone(),
                commit,
            },
        );
        Ok((checkout, module))
    }

    /// Why the module is not in the checkout of `commit`. A pin from the lock may be
    /// older than the path, which only moving the pin helps.
    fn missing_path(&self, source: &GitSource, url: &str, commit: &str) -> String {
        let message = format!(
            "Git module path '{}' does not exist at commit {commit} of '{url}'",
            source.path.display()
        );
        let locked = !self.update
            && self.deployment_records().any(|(_, record)| {
                record.url == url && record.reference == source.reference && record.commit == commit
            });
        if !locked {
            return message;
        }
        format!(
            "{message}, which lock.yaml pins for ref '{}'; if the path was added later, \
             run `{}` (it moves every Git pin of the deployment)",
            source.reference,
            update_command(self.manifest.as_deref())
        )
    }

    /// Loaded records of this deployment, including those of modules it no longer has.
    fn deployment_records(&self) -> impl Iterator<Item = (&String, &Record)> {
        self.loaded
            .iter()
            .filter(|(namespace, _)| namespace.split('/').next() == Some(self.deployment.as_str()))
    }

    /// The commit the lock already holds for this URL and ref, for an instance that
    /// has no record of its own.
    fn pin_of(&self, key: &(String, String)) -> Result<Option<(String, String)>> {
        let mut records = self
            .deployment_records()
            .filter(|(_, record)| record.url == key.0 && record.reference == key.1);
        let Some((first, pin)) = records.next() else {
            return Ok(None);
        };
        if let Some((other, record)) = records.find(|(_, record)| record.commit != pin.commit) {
            return Err(disagreement(
                &update_command(self.manifest.as_deref()),
                key,
                (first, &pin.commit),
                (other, &record.commit),
            ));
        }
        Ok(Some((first.clone(), pin.commit.clone())))
    }

    /// The pinned (or newly fetched) commit of `url`, and its checkout.
    fn acquire(
        &mut self,
        repo: &Path,
        url: &str,
        reference: &str,
        pinned: Option<&str>,
    ) -> Result<(String, PathBuf)> {
        if !repo.exists() {
            self.initialize(repo)?;
        }
        // Naming the repository keeps Git from using one further up when this one is broken.
        let git_dir = format!("--git-dir={}", git_path(repo)?);
        let commit = if let Some(commit) = pinned {
            validate_commit(commit)?;
            let object = format!("{commit}^{{commit}}");
            let exists = [git_dir.as_str(), "cat-file", "-e", &object];
            if self.git(&self.cache, &exists).is_err() {
                // Never fetch the mutable ref as a substitute for a missing pin.
                self.git(
                    &self.cache,
                    &[&git_dir, "fetch", "--no-tags", "--", url, commit],
                )?;
                self.git(&self.cache, &exists)?;
            }
            commit.to_owned()
        } else {
            let fetch = [&git_dir, "fetch", "--no-tags", "--", url, reference];
            self.git(&self.cache, &fetch)
                .map_err(|error| explain_ref(reference, error))?;
            let commit = self.git(
                &self.cache,
                &[&git_dir, "rev-parse", "--verify", "FETCH_HEAD^{commit}"],
            )?;
            let commit = commit.trim().to_owned();
            validate_commit(&commit)?;
            commit
        };
        let checkout = materialize(&self.cache, repo, url, &commit, &self.cancel)?;
        Ok((commit, checkout))
    }

    /// Initialise beside the final place and rename, so that an interrupted run
    /// leaves no half-made repository there.
    fn initialize(&self, repo: &Path) -> Result<()> {
        let parent = repo.parent().context("repository cache parent")?;
        fs::create_dir_all(parent)?;
        let staging = tempfile::Builder::new()
            .prefix(".repo-")
            .tempdir_in(parent)?;
        let stage = git_path(staging.path())?;
        self.git(parent, &["init", "--bare", "--template=", "--", &stage])?;
        fs::rename(staging.path(), repo)?;
        Ok(())
    }

    fn is_damaged(&self, repo: &Path) -> bool {
        repo.exists()
            && git_path(repo).is_ok_and(|repo| {
                self.git(&self.cache, &[&format!("--git-dir={repo}"), "fsck"])
                    .is_err()
            })
            && self.cancel.check().is_ok()
    }

    /// Acquire into a new repository. The old one comes back if that fails too, so an
    /// unreachable remote never costs the cache.
    fn rebuild(
        &mut self,
        repo: &Path,
        url: &str,
        reference: &str,
        pinned: Option<&str>,
    ) -> Result<(String, PathBuf)> {
        let aside = tempfile::Builder::new()
            .prefix(".damaged-")
            .tempdir_in(repo.parent().context("repository cache parent")?)?;
        let old = aside.path().join("repo");
        fs::rename(repo, &old)?;
        let acquired = self.acquire(repo, url, reference, pinned);
        if acquired.is_err() {
            if repo.exists() {
                fs::remove_dir_all(repo)?;
            }
            fs::rename(&old, repo)?;
        }
        acquired
    }

    /// Atomically publish all successful pins to `root/lock.yaml`.
    ///
    /// # Errors
    /// Refuses a failed transaction and reports serialization or filesystem errors.
    pub(crate) fn finish(&mut self) -> Result<()> {
        self.check_cancelled()?;
        ensure!(
            self.lock.is_some(),
            "source transaction has already finished"
        );
        ensure!(
            !self.failed,
            "cannot write lockfile after failed Git resolution"
        );
        if self.update {
            // A removed module's record must not keep the old commit, or the next
            // instance of the same URL and ref would find two.
            for (namespace, record) in &mut self.records {
                let key = (record.url.clone(), record.reference.clone());
                if namespace.split('/').next() == Some(self.deployment.as_str())
                    && let Some((_, commit)) = self.resolved.get(&key)
                {
                    record.commit.clone_from(commit);
                }
            }
        }
        if self.records.is_empty() {
            self.lock.take();
            return Ok(());
        }
        let serialized = serde_yaml::to_string(&Lock {
            version: 1,
            modules: self.records.clone(),
        })?;
        let mut file = tempfile::NamedTempFile::new_in(self.root.join(".reiny"))?;
        file.write_all(serialized.as_bytes())?;
        file.as_file().sync_all()?;
        self.cancel.publish(|| {
            file.persist(self.root.join("lock.yaml"))
                .context("publish Git module lockfile")?;
            Ok(())
        })?;
        self.lock.take();
        Ok(())
    }
}

fn materialize(
    cache: &Path,
    repo: &Path,
    url: &str,
    commit: &str,
    cancel: &CancelToken,
) -> Result<PathBuf> {
    let checkout = cache
        .join("checkouts")
        .join(hash(format!("{url}\0{commit}").as_bytes()));
    let usable = checkout.exists()
        && git(
            cache,
            &[
                &format!("--git-dir={}", git_path(&checkout.join(".git"))?),
                "rev-parse",
                "--verify",
                "HEAD",
            ],
            cancel,
        )
        .is_ok();
    cancel.check()?;
    if !usable {
        fs::create_dir_all(checkout.parent().context("checkout cache parent")?)?;
        let staging = tempfile::Builder::new()
            .prefix(".checkout-")
            .tempdir_in(checkout.parent().context("checkout parent")?)?;
        let repo_arg = git_path(repo)?;
        let stage_arg = git_path(staging.path())?;
        let result = (|| {
            git(
                cache,
                &[
                    "clone",
                    "--no-checkout",
                    "--shared",
                    "--template=",
                    "--",
                    &repo_arg,
                    &stage_arg,
                ],
                cancel,
            )?;
            git(
                staging.path(),
                &[
                    &format!("--git-dir={}", git_path(&staging.path().join(".git"))?),
                    &format!("--work-tree={stage_arg}"),
                    "checkout",
                    "--detach",
                    "--force",
                    commit,
                    "--",
                ],
                cancel,
            )?;
            cancel.check()?;
            if checkout.exists() {
                fs::remove_dir_all(&checkout)?;
            }
            fs::rename(staging.path(), &checkout)?;
            Ok::<(), anyhow::Error>(())
        })();
        result?;
    }
    checkout.canonicalize().context("canonicalize Git checkout")
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn validate_commit(commit: &str) -> Result<()> {
    ensure!(
        (commit.len() == 40 || commit.len() == 64)
            && commit.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid locked Git commit"
    );
    Ok(())
}

fn validate_path(path: &Path) -> Result<()> {
    ensure!(
        path.components()
            .all(|part| matches!(part, Component::Normal(_) | Component::CurDir)),
        "Git module path must stay inside the checkout"
    );
    Ok(())
}

fn validate_url(url: &str) -> Result<()> {
    ensure!(
        !url.is_empty() && !url.starts_with('-'),
        "invalid Git repository location"
    );
    if let Some((scheme, rest)) = url.split_once("://") {
        ensure!(
            matches!(scheme, "https" | "http" | "ssh" | "git" | "file"),
            "unsupported Git URL scheme"
        );
        ensure!(
            !rest.contains(['?', '#']),
            "Git URL must not contain query credentials or fragments"
        );
        let authority = rest.split('/').next().unwrap_or_default();
        if let Some((user, _)) = authority.rsplit_once('@') {
            ensure!(
                scheme == "ssh" && !user.contains([':', '%']),
                "Git URL must not contain inline credentials"
            );
        }
    }
    Ok(())
}

fn repository_url(url: &str, base: &Path) -> Result<String> {
    // SCP-like SSH syntax, including user@host:path, is not a filesystem path.
    let scp = url
        .split_once(':')
        .is_some_and(|(host, _)| !host.contains(['/', '\\']) && host.len() > 1);
    if url.contains("://") || scp {
        return Ok(url.to_owned());
    }
    let path = Path::new(url);
    let path = if path.is_absolute() {
        path.to_owned()
    } else {
        base.join(path)
    };
    git_path(
        &path
            .canonicalize()
            .context("resolve local Git repository")?,
    )
}

fn git_path(path: &Path) -> Result<String> {
    let text = path.to_str().context("non-UTF-8 Git path")?;
    #[cfg(windows)]
    {
        // Git interprets Rust's canonical \\?\C:\ prefix as SCP/SSH syntax.
        let text = if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
            format!("//{unc}")
        } else {
            text.strip_prefix(r"\\?\").unwrap_or(text).to_owned()
        };
        Ok(text.replace('\\', "/"))
    }
    #[cfg(not(windows))]
    {
        Ok(text.to_owned())
    }
}

/// Git fetches a commit only by its full id, but reports that the ref is missing.
fn explain_ref(reference: &str, error: anyhow::Error) -> anyhow::Error {
    let abbreviated = (4..40).contains(&reference.len())
        && reference.bytes().all(|byte| byte.is_ascii_hexdigit());
    if abbreviated {
        error.context(format!(
            "if '{reference}' is an abbreviated commit id, write the full 40-character id"
        ))
    } else {
        error
    }
}

fn git(cwd: &Path, args: &[&str], cancel: &CancelToken) -> Result<String> {
    let ssh = std::env::var_os("GIT_SSH_COMMAND")
        .filter(|command| !command.is_empty())
        .map_or_else(
            || "ssh -oBatchMode=yes".into(),
            |mut command| {
                command.push(" -oBatchMode=yes");
                command
            },
        );
    let mut command = Command::new("git");
    command
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "protocol.ext.allow=never",
        ])
        .args(args)
        .current_dir(cwd)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("GIT_SSH_COMMAND", ssh);
    for name in REPOSITORY_VARIABLES {
        command.env_remove(name);
    }
    let mut stdout = String::new();
    let mut stderr = String::new();
    let status = runner::run(command, cancel, |stream, text| {
        let output = if stream == Stream::Stdout {
            &mut stdout
        } else {
            &mut stderr
        };
        output.push_str(text);
        output.push('\n');
        Ok(())
    })
    .context("run Git")?;
    if !status.success() {
        bail!(
            "Git {} failed: {}",
            args.iter()
                .find(|arg| !arg.starts_with('-'))
                .copied()
                .unwrap_or_default(),
            stderr.trim()
        );
    }
    Ok(stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn the_update_command_survives_a_shell() {
        assert_eq!(
            update_command(Some(Path::new("/srv/robot/sim.yaml"))),
            "reiny update /srv/robot/sim.yaml"
        );
        assert_eq!(
            update_command(Some(Path::new("/srv/nop's robot/sim.yaml"))),
            r"reiny update '/srv/nop'\''s robot/sim.yaml'"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_quoted_word_is_one_argument_for_sh() -> Result<()> {
        for text in [
            "/srv/robot",
            "/srv/nop's robot",
            r"/srv/a\b",
            r"/srv/end\",
            "/srv/$HOME;x|y&z",
            // Nothing but `$` asks for quotes here.
            "/srv/$HOME",
            "/srv/(*?)[a]{b,c}",
            "/srv/two\nlines",
            "~",
            "-x",
            "",
        ] {
            let script = format!("printf '%s|' {}", shell_word(text));
            let read = std::process::Command::new("sh")
                .args(["-c", &script])
                .output()?;
            assert_eq!(String::from_utf8_lossy(&read.stdout), format!("{text}|"));
        }
        // `printf` prints the same for no argument at all, so the word itself is checked.
        assert_eq!(shell_word(""), "''");
        // sh would read a backslash inside quotes as it stands; fish would not.
        assert_eq!(shell_word(r"a\b"), r"'a'\\'b'");
        Ok(())
    }

    #[test]
    fn only_a_broken_repository_counts_as_damaged() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let resolver = SourceResolver::open(directory.path(), false)?;
        let repo = resolver.cache.join("repos/one");
        assert!(!resolver.is_damaged(&repo), "there is nothing to rebuild");
        resolver.initialize(&repo)?;
        assert!(!resolver.is_damaged(&repo), "a sound repository");
        fs::write(repo.join("HEAD"), "")?;
        assert!(resolver.is_damaged(&repo));
        resolver.cancel.cancel();
        assert!(
            !resolver.is_damaged(&repo),
            "a cancelled check says nothing about the repository"
        );
        Ok(())
    }
}
