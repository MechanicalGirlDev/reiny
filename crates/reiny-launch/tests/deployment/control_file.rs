//! An unreadable endpoint file is stale only while no owner holds the root.

use super::*;

const DAMAGED: [&str; 3] = ["", "{\"version\":1,", "not json"];

fn damaged_root(content: &str) -> Result<tempfile::TempDir> {
    let root = tempfile::tempdir()?;
    std::fs::create_dir(root.path().join(".reiny"))?;
    std::fs::write(root.path().join(".reiny/control.json"), content)?;
    Ok(root)
}

#[test]
fn an_unreadable_control_file_without_an_owner_is_stale() -> Result<()> {
    for content in DAMAGED {
        let root = damaged_root(content)?;
        assert!(DeploymentClient::find(root.path())?.is_none());
        // Also when an earlier owner left its lock file behind.
        std::fs::write(root.path().join(".reiny/owner.lock"), "")?;
        assert!(DeploymentClient::find(root.path())?.is_none());
    }
    Ok(())
}

#[test]
fn another_reader_of_a_damaged_control_file_is_not_taken_for_an_owner() -> Result<()> {
    let root = damaged_root(DAMAGED[0])?;
    // What a second `find` holds while it looks.
    let reader = std::fs::File::create(root.path().join(".reiny/owner.lock"))?;
    reader.lock_shared()?;
    assert!(DeploymentClient::find(root.path())?.is_none());
    reader.unlock()?;
    Ok(())
}

#[test]
fn an_unreadable_control_file_of_a_locked_root_is_an_error() -> Result<()> {
    for content in DAMAGED {
        let root = damaged_root(content)?;
        let lock = std::fs::File::create(root.path().join(".reiny/owner.lock"))?;
        lock.lock()?;
        let error = DeploymentClient::find(root.path())
            .err()
            .context("a live owner was reported as absent")?;
        assert!(format!("{error:#}").contains("control.json"), "{error:#}");
        lock.unlock()?;
    }
    Ok(())
}
