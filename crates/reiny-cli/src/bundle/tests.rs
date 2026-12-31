use super::*;

#[test]
fn system_libraries_stay_out_of_the_bundle() {
    for system in [
        "/lib/x86_64-linux-gnu/libc.so.6",
        "/lib64/ld-linux-x86-64.so.2",
        "/usr/lib/x86_64-linux-gnu/libstdc++.so.6",
        "/usr/lib64/libm.so.6",
        "linux-vdso.so.1",
    ] {
        assert!(is_system_lib(system), "{system} should be a system library");
    }
    for ours in [
        "/home/nop/dev/robot/target/release/libmylib.so",
        "/opt/robot/lib/libdriver.so",
        "./libplugin.so",
    ] {
        assert!(!is_system_lib(ours), "{ours} has to be bundled");
    }
    assert!(!is_system_lib("/home/nop/usr/lib/libmine.so"));
}

/// The modules below one call share a directory: a file they have alike is taken once, and
/// two that differ are not put over one another.
#[test]
fn files_of_one_call_are_merged_only_when_they_are_alike() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let [one, same, other] = ["one", "same", "other"].map(|name| directory.path().join(name));
    std::fs::write(&one, "a")?;
    std::fs::write(&same, "a")?;
    std::fs::write(&other, "b")?;
    let mut files = super::calls::Files::default();

    files.add("lib.so".into(), one.clone(), false)?;
    files.add("lib.so".into(), same, true)?;
    let error = files
        .add("lib.so".into(), other.clone(), false)
        .err()
        .context("merged")?;

    let message = error.to_string();
    for part in [one, other] {
        assert!(message.contains(&part.display().to_string()), "{message}");
    }
    Ok(())
}
