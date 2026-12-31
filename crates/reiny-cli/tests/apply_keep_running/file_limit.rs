//! The limit of open files: the owner raises its own, and its modules keep the old one.

use std::os::unix::fs::FileTypeExt as _;

use super::*;

/// Far too few for the sessions of `MODULES` modules.
const SOFT: &str = "64";
const MODULES: [&str; 6] = ["one", "two", "three", "four", "five", "six"];

/// The soft and hard limit of open files of the process `pid`.
fn open_files(pid: &str) -> Result<(String, String)> {
    let limits = std::fs::read_to_string(format!("/proc/{pid}/limits"))?;
    let mut values = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max open files"))
        .context("no limit of open files")?
        .split_whitespace()
        .map(str::to_owned);
    Ok((
        values.next().context("no soft limit")?,
        values.next().context("no hard limit")?,
    ))
}

#[test]
fn a_deployment_starts_with_a_limit_that_its_sessions_exceed() -> Result<()> {
    let mut deployment = Deployment::new()?;
    deployment.describe(&MODULES.map(|name| (name, Behaviour::Healthy)))?;
    let (_, hard) = open_files("self")?;
    let applied = Command::new("sh")
        .args(["-c", "ulimit -S -n \"$0\" && exec \"$@\"", SOFT, BIN])
        .args(["apply", "--detach", "--ready-timeout", READY])
        .arg(deployment.root.path())
        .output()?;
    ensure!(applied.status.success(), "apply: {}", stderr(&applied));
    let status = deployment.status()?;
    let owner = open_files(&status.owner_pid.to_string())?;
    let wanted = hard.parse::<u64>().map_or(65_536, |hard| hard.min(65_536));
    assert_eq!(owner, (wanted.to_string(), hard.clone()));
    for name in MODULES {
        let pid = deployment.pid(&status, name)?;
        assert_eq!(
            open_files(&pid.to_string())?,
            (SOFT.to_owned(), hard.clone()),
            "{name}"
        );
        // What it is to hold on to has a number above its limit, and works.
        let (mut marks, mut pipes) = (0, 0);
        for open in std::fs::read_dir(format!("/proc/{pid}/fd"))? {
            let open = open?.path();
            let number: u64 = open
                .file_name()
                .and_then(|number| number.to_str())
                .context("no number")?
                .parse()?;
            if number < 3 {
                continue;
            }
            let target = std::fs::read_link(&open)?;
            if target.extension().is_some_and(|end| end == "lock") {
                // It says who holds it, which was written under the raised limit.
                let record = std::fs::read_to_string(&target)?;
                assert!(record.contains(&format!("\n{pid} (")), "{name}: {record:?}");
                assert!(number > 64, "{name}: the mark has number {number}");
                marks += 1;
            } else if std::fs::metadata(&open)?.file_type().is_fifo() {
                pipes += 1;
            }
        }
        assert!(
            marks >= 1 && pipes >= 1,
            "{name}: {marks} marks, {pipes} pipes"
        );
    }
    let first = deployment.pid(&status, MODULES[0])?;
    deployment.stop_leaves_nothing(first)
}
