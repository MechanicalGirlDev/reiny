use std::fs;
use std::path::PathBuf;

use super::*;

fn tree() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("checkout");
    fs::create_dir_all(root.join("a/b")).unwrap();
    fs::create_dir_all(directory.path().join("checkout-other")).unwrap();
    (directory, root)
}

fn refused(root: &std::path::Path, base: &str, written: &str) -> String {
    let error = local_source("d/m", root, &root.join(base), Path::new(written)).unwrap_err();
    format!("{error:#}")
}

#[test]
fn a_local_source_stays_inside_the_checkout() {
    let (directory, root) = tree();
    let canonical = root.canonicalize().unwrap();
    let inside = |base: &str, written: &str| {
        local_source("d/m", &root, &root.join(base), Path::new(written)).unwrap()
    };
    assert_eq!(inside("a", "b"), canonical.join("a/b"));
    assert_eq!(inside("a/b", ".."), canonical.join("a"));
    assert_eq!(inside("a", ".."), canonical);
    let leaves = "d/m: source '../..' leaves the Git checkout";
    assert_eq!(refused(&root, "a", "../.."), leaves);
    // A sibling whose name starts like the checkout's is outside it.
    assert!(refused(&root, "a", "../../checkout-other").contains("leaves"));
    let absolute = directory.path().join("checkout-other");
    assert!(refused(&root, "a", absolute.to_str().unwrap()).contains("leaves"));
    assert!(refused(&root, "a", "missing").contains("missing"));
}

#[cfg(unix)]
#[test]
fn a_symlink_cannot_lead_out_of_the_checkout() {
    use std::os::unix::fs::symlink;
    let (directory, root) = tree();
    let outside = directory.path().join("checkout-other");
    symlink(&outside, root.join("out")).unwrap();
    assert!(refused(&root, "a", "../out").contains("leaves"));
    // `..` is taken after the link, as the file system does.
    fs::create_dir_all(directory.path().join("deep/x")).unwrap();
    symlink(directory.path().join("deep/x"), root.join("x")).unwrap();
    assert!(refused(&root, "a", "../x/..").contains("leaves"));
    // The manifest of a directory inside may itself be a link to outside.
    fs::write(outside.join("main.yaml"), "version: 5\n").unwrap();
    symlink(outside.join("main.yaml"), root.join("a/b/main.yaml")).unwrap();
    assert!(refused(&root, "a", "b").contains("leaves"));
    // A link that stays inside is fine.
    symlink(root.join("a"), root.join("alias")).unwrap();
    let kept = local_source("d/m", &root, &root, Path::new("alias")).unwrap();
    assert_eq!(kept, root.canonicalize().unwrap().join("a"));
}

#[test]
fn a_fetched_manifest_names_only_remote_repositories() {
    for url in [
        "https://example.com/r.git",
        "http://example.com/r.git",
        "ssh://git@example.com/r.git",
        "ssh://localhost/r.git",
        "git://example.com/r.git",
        "git@example.com:org/r.git",
    ] {
        fetched_url("d/m", url).unwrap();
    }
    for url in [
        "../r",
        "/srv/r",
        "r",
        "file:///srv/r",
        r"C:\r",
        "C:/r",
        "host:path",
        "./user@host:path",
        "user@host::path",
        "ext::sh -c true",
        "ext::user@host:path",
    ] {
        let error = fetched_url("d/m", url).unwrap_err().to_string();
        assert_eq!(
            error, "d/m: a fetched manifest may not reference a local Git repository",
            "{url}"
        );
    }
}
