use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use super::*;

/// A package with the given bins, as a member of nothing unless `manifest` says so.
fn package(directory: &Path, name: &str, bins: &[&str], extra: &str) {
    let mut manifest =
        format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n{extra}");
    for bin in bins {
        let _ = write!(manifest, "[[bin]]\nname = \"{bin}\"\npath = \"main.rs\"\n");
    }
    write(&directory.join("Cargo.toml"), &manifest);
    write(&directory.join("main.rs"), "fn main() {}\n");
}

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn workspace(directory: &Path, members: &str) {
    write(
        &directory.join("Cargo.toml"),
        &format!("[workspace]\nresolver = \"3\"\nmembers = [{members}]\n"),
    );
}

fn run(from: &Path, checkout: Option<&Path>, bins: &[&str]) -> Result<Located> {
    let environment: Environment = std::env::vars_os().collect();
    locate(
        &Origin::Cargo,
        from,
        checkout,
        bins,
        &environment,
        &CancelToken::default(),
    )
}

fn found(from: &Path, checkout: Option<&Path>, bins: &[&str]) -> Workspace {
    match run(from, checkout, bins).unwrap() {
        Located::Cargo(workspace) => workspace,
        Located::Prebuilt(_) => unreachable!("asked Cargo"),
    }
}

fn refused(from: &Path, checkout: Option<&Path>, bins: &[&str]) -> String {
    format!("{:#}", run(from, checkout, bins).err().unwrap())
}

#[test]
fn the_position_of_the_leaf_tells_two_workspaces_apart() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    for side in ["left", "right"] {
        workspace(&root.join(side), "\"app\", \"tool\"");
        package(
            &root.join(side).join("app"),
            &format!("{side}-app"),
            &["node"],
            "",
        );
        package(
            &root.join(side).join("tool"),
            &format!("{side}-tool"),
            &["helper"],
            "",
        );
        fs::create_dir_all(root.join(side).join("app/leaf/deep")).unwrap();
    }
    for side in ["left", "right"] {
        // The nearest Cargo.toml is the member's; Cargo answers for its workspace.
        let found = found(
            &root.join(side).join("app/leaf/deep"),
            None,
            &["node", "helper"],
        );
        assert_eq!(found.manifest, root.join(side).join("Cargo.toml"));
        assert_eq!(found.packages["node"], format!("{side}-app"));
        assert_eq!(found.packages["helper"], format!("{side}-tool"));
    }
}

#[test]
fn zero_or_several_matches_are_errors() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    workspace(root, "\"a\", \"b\"");
    package(&root.join("a"), "first", &["node"], "");
    package(&root.join("b"), "second", &["node"], "");
    let several = refused(root, None, &["node"]);
    for part in ["`node`", "`first`", "`second`"] {
        assert!(several.contains(part), "{several}");
    }
    assert!(refused(root, None, &["absent"]).contains("no bin target `absent`"));
    package(&root.join("b"), "second", &["gated"], "");
    let gated = fs::read_to_string(root.join("b/Cargo.toml")).unwrap();
    write(
        &root.join("b/Cargo.toml"),
        &format!("{gated}required-features = [\"f\"]\n[features]\nf = []\n"),
    );
    assert!(refused(root, None, &["gated"]).contains("required-features"));
}

#[test]
fn a_prebuilt_directory_never_calls_cargo() {
    let directory = tempfile::tempdir().unwrap();
    let environment = Environment::from([("CARGO".into(), "/no/such/cargo".into())]);
    let located = locate(
        &Origin::BinDir(Path::new("vendor/bin")),
        directory.path(),
        None,
        &["node"],
        &environment,
        &CancelToken::default(),
    )
    .unwrap();
    assert!(matches!(located, Located::Prebuilt(path) if path == Path::new("vendor/bin")));
}

#[test]
fn the_search_stays_inside_the_checkout() {
    let directory = tempfile::tempdir().unwrap();
    let outer = directory.path().canonicalize().unwrap();
    let checkout = outer.join("checkout");
    package(&outer, "above", &["node"], "[workspace]\n");
    fs::create_dir_all(checkout.join("leaf")).unwrap();
    let error = refused(&checkout.join("leaf"), Some(&checkout), &["node"]);
    assert!(error.contains("no Cargo.toml"), "{error}");
    // The checkout root itself is still searched.
    package(&checkout, "within", &["node"], "[workspace]\n");
    let found = found(&checkout.join("leaf"), Some(&checkout), &["node"]);
    assert_eq!(found.packages["node"], "within");
    // A leaf that is not in the checkout at all is refused.
    assert!(refused(&outer, Some(&checkout), &["node"]).contains("leaves"));
}

#[test]
fn a_workspace_or_a_member_outside_the_checkout_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let outer = directory.path().canonicalize().unwrap();
    let checkout = outer.join("checkout");
    workspace(&outer, "\"checkout\"");
    package(&checkout, "within", &["node"], "");
    let error = refused(&checkout, Some(&checkout), &["node"]);
    assert!(error.contains("outside the Git checkout"), "{error}");

    workspace(&checkout, "\"../sibling\"");
    write(&outer.join("Cargo.toml"), "");
    package(
        &outer.join("sibling"),
        "sibling",
        &["node"],
        "workspace = \"../checkout\"\n",
    );
    let error = refused(&checkout, Some(&checkout), &["node"]);
    assert!(error.contains("outside the Git checkout"), "{error}");
}

#[cfg(unix)]
#[test]
fn a_cargo_toml_that_links_out_of_the_checkout_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let outer = directory.path().canonicalize().unwrap();
    let checkout = outer.join("checkout");
    package(&outer.join("other"), "other", &["node"], "[workspace]\n");
    fs::create_dir_all(&checkout).unwrap();
    std::os::unix::fs::symlink(outer.join("other/Cargo.toml"), checkout.join("Cargo.toml"))
        .unwrap();
    let error = refused(&checkout, Some(&checkout), &["node"]);
    assert!(error.contains("outside the Git checkout"), "{error}");
}

#[test]
fn the_nested_workspace_failure_names_the_exclude() {
    let directory = tempfile::tempdir().unwrap();
    let outer = directory.path().canonicalize().unwrap();
    let checkout = outer.join(".reiny/cache/checkout");
    workspace(&outer, "");
    package(&checkout, "fetched", &["node"], "");
    let error = refused(&checkout, Some(&checkout), &["node"]);
    assert!(
        error.contains("add `exclude = [\".reiny\"]` to the [workspace]"),
        "{error}"
    );
    write(
        &outer.join("Cargo.toml"),
        "[workspace]\nmembers = []\nexclude = [\".reiny\"]\n",
    );
    assert_eq!(
        found(&checkout, Some(&checkout), &["node"]).packages["node"],
        "fetched"
    );
}

/// Elsewhere than in a cache, and below the workspace of the checkout itself, the `exclude`
/// would be the wrong advice.
#[test]
fn a_nested_workspace_elsewhere_is_not_answered_with_the_exclude() {
    for (checkout, package_directory) in [
        // Not fetched at all.
        (None, "plain"),
        (Some(".reiny/own"), ".reiny/own/package"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let outer = directory.path().canonicalize().unwrap();
        workspace(&outer, "");
        let checkout = checkout.map(|checkout| outer.join(checkout));
        if let Some(checkout) = &checkout {
            workspace(checkout, "");
        }
        let at = outer.join(package_directory);
        package(&at, "nested", &["node"], "");

        let error = refused(&at, checkout.as_deref(), &["node"]);

        assert!(error.contains("cargo metadata for"), "{error}");
        assert!(!error.contains("add `exclude = [\".reiny\"]`"), "{error}");
    }
}
