use super::*;
use crate::describe;
use crate::manifest_tests::Fixture;

/// A catalog with `app.State`, `app.Request` and `app.Response`.
fn fixture(name: &str) -> Fixture {
    let fixture = Fixture::new(name);
    fixture.write("proto/types.proto", "");
    fixture.write(
        "schema.yaml",
        "version: 3\nschema:\n  project: {name: app}\n  exported_types:\n    State: {proto: proto/types.proto, message: app.State}\n    Request: {proto: proto/types.proto, message: app.Request}\n    Response: {proto: proto/types.proto, message: app.Response}\n",
    );
    fixture
}

fn generate(fixture: &Fixture) -> Result<Option<String>> {
    let leaves = find_leaves(fixture.root())?;
    render(&leaves, &describe(fixture.root())?)
}

fn refused(fixture: &Fixture) -> String {
    format!("{:#}", generate(fixture).unwrap_err())
}

fn listing(fixture: &Fixture, leaves: &[&str]) {
    fixture.write(
        "Cargo.toml",
        &format!("[package]\nname = \"app\"\n[package.metadata.reiny]\nleaves = {leaves:?}\n"),
    );
}

#[test]
fn only_a_main_yaml_with_impl_is_a_leaf() {
    let fixture = fixture("leaf-discovery");
    assert_eq!(generate(&fixture).unwrap(), None);
    // A version 3 manifest, a root and a file that is no YAML at all stay what they were.
    for text in [
        "version: 3\nrun: {bin: app, provider: p}\n",
        "version: 5\ndeployment: d\n",
        "invalid yaml: [",
    ] {
        fixture.write("main.yaml", text);
        assert_eq!(generate(&fixture).unwrap(), None, "{text}");
    }
    fixture.write("main.yaml", "version: 5\nimpl: {bin: app}\n");
    assert!(
        generate(&fixture)
            .unwrap()
            .unwrap()
            .contains("pub mod app {")
    );
    fixture.write("main.yaml", "version: 3\nimpl: {bin: app}\n");
    let error = refused(&fixture);
    assert!(
        error.contains("main.yaml") && error.contains("version 3"),
        "{error}"
    );
}

#[test]
fn a_leaf_with_a_mistake_in_its_yaml_is_refused() {
    let fixture = fixture("leaf-broken");
    for text in [
        "version: 5\nimpl: {bin: app}\nin: {p: app.State, p: app.State}\n",
        "version: 5\nimpl: {bin: app}\nimpl: {bin: other}\n",
        "version: 5\nimpl: {bin: app}\nin: [\n",
    ] {
        fixture.write("main.yaml", text);
        let error = refused(&fixture);
        assert!(error.contains("main.yaml"), "{text}: {error}");
    }
}

#[test]
fn listed_leaves_replace_main_yaml_and_must_be_leaves() {
    let fixture = fixture("leaf-list");
    fixture.write("main.yaml", "version: 5\nimpl: {bin: unlisted}\n");
    fixture.write("a/main.yaml", "version: 5\nimpl: {bin: scan-filter}\n");
    fixture.write(
        "b/main.yaml",
        "version: 5\nimpl: {component: sender, revision: \"7\"}\n",
    );
    listing(&fixture, &["a/main.yaml", "b/main.yaml"]);
    let generated = generate(&fixture).unwrap().unwrap();
    assert!(generated.contains("pub mod scan_filter {"), "{generated}");
    assert!(generated.contains("pub mod sender {"), "{generated}");
    assert!(generated.contains("pub const REVISION: &str = \"7\";"));
    assert_eq!(generated.matches("REVISION").count(), 1);
    assert!(!generated.contains("unlisted"));

    listing(&fixture, &["a/main.yaml", "c/main.yaml"]);
    assert!(refused(&fixture).contains("c/main.yaml"));
    fixture.write("c/main.yaml", "version: 3\nrun: {bin: c, provider: p}\n");
    assert!(refused(&fixture).contains("c/main.yaml"));
    fixture.write(
        "Cargo.toml",
        "[package]\nname = \"app\"\n[package.metadata.reiny]\nleafs = []\n",
    );
    assert!(refused(&fixture).contains("leafs"));
}

#[test]
fn two_leaves_cannot_share_a_module_name() {
    let fixture = fixture("leaf-twice");
    fixture.write("a/main.yaml", "version: 5\nimpl: {bin: tweet-gen}\n");
    fixture.write(
        "b/main.yaml",
        "version: 5\nimpl: {component: tweet_gen, revision: \"1\"}\n",
    );
    listing(&fixture, &["a/main.yaml", "b/main.yaml"]);
    let error = refused(&fixture);
    for part in ["tweet_gen", "a/main.yaml", "b/main.yaml"] {
        assert!(error.contains(part), "{error}");
    }
}

#[test]
fn unknown_types_name_collisions_and_unusable_names_are_refused() {
    let fixture = fixture("leaf-errors");
    for (ports, expected) in [
        ("in: {p: app.Unknown}", "app.Unknown"),
        (
            "out: {p: {type: app.Request, response: app.Missing}}",
            "app.Missing",
        ),
        (
            "in: {JointState: app.State, joint_state: app.State}",
            "`JointState` and `joint_state`",
        ),
        ("out: {a-b: app.State, a_b: app.State}", "`a-b` and `a_b`"),
        ("in: {Self: app.State}", "`Self`"),
        ("in: {self: app.State}", "`self`"),
        ("in: {super: app.State}", "`super`"),
        ("in: {crate: app.State}", "`crate`"),
        ("in: {_: app.State}", "`_`"),
        ("in: {1st: app.State}", "`1st`"),
    ] {
        fixture.write(
            "main.yaml",
            &format!("version: 5\nimpl: {{bin: app}}\n{ports}\n"),
        );
        let error = refused(&fixture);
        assert!(
            error.contains("main.yaml") && error.contains(expected),
            "{ports}: {error}"
        );
    }
    fixture.write("main.yaml", "version: 5\nimpl: {bin: super}\n");
    assert!(refused(&fixture).contains("`super`"));
}

#[test]
fn ports_are_snake_case_functions_and_keywords_are_raw() {
    let fixture = fixture("leaf-names");
    fixture.write(
        "main.yaml",
        "version: 5\nimpl: {bin: app}\nin: {TimelineRequest: app.State, type: app.State, gen: app.State}\nout: {TimelineRequest: app.State}\n",
    );
    let generated = generate(&fixture).unwrap().unwrap();
    for name in ["fn timeline_request<", "fn r#type<", "fn r#gen<"] {
        assert!(generated.contains(name), "{generated}");
    }
    // The port keeps the name the leaf wrote.
    assert!(
        generated.contains("h.input(\"TimelineRequest\")"),
        "{generated}"
    );
    assert!(
        generated.contains("h.output(\"TimelineRequest\")"),
        "{generated}"
    );
}

/// A fetched package may not have its leaves read from outside its checkout.
#[cfg(unix)]
#[test]
fn leaves_do_not_leave_the_checkout() {
    let directory = Fixture::new("leaf-boundary");
    let (checkout, outside) = (directory.path("checkout"), directory.path("outside"));
    let leaf = "version: 5\nimpl: {bin: a}\n";
    for (name, main, listed) in [
        ("linked", true, None),
        ("listed", false, Some("../../outside/leaf.yaml")),
        ("link-listed", false, Some("leaf.yaml")),
    ] {
        let package = checkout.join(name);
        std::fs::create_dir_all(&package).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("leaf.yaml"), leaf).unwrap();
        if let Some(listed) = listed {
            std::fs::write(
                package.join("Cargo.toml"),
                format!("[package.metadata.reiny]\nleaves = [\"{listed}\"]\n"),
            )
            .unwrap();
        }
        let link = match (main, listed) {
            (true, _) => Some("main.yaml"),
            (false, Some("leaf.yaml")) => Some("leaf.yaml"),
            _ => None,
        };
        if let Some(link) = link {
            std::os::unix::fs::symlink(outside.join("leaf.yaml"), package.join(link)).unwrap();
        }

        let error = find_leaves_within(&package, Some(&checkout)).unwrap_err();

        assert!(
            format!("{error:#}").contains("leaves the Git checkout"),
            "{name}: {error:#}"
        );
        // Without a boundary, and for a package outside the checkout, they are read.
        assert_eq!(
            find_leaves_within(&package, None).unwrap().len(),
            1,
            "{name}"
        );
        assert_eq!(
            find_leaves_within(&package, Some(&outside)).unwrap().len(),
            1,
            "{name}"
        );
    }
}
