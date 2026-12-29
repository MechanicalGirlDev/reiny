use super::*;

#[test]
fn manifest_search_takes_the_nearest_one_upward() {
    let f = Fixture::new("upward");
    f.write("proto/shared.proto", "");
    f.write(
        "schema.yaml",
        r"
{version: 3,schema: {shared_types: {Shared: {proto: proto/shared.proto,message: ws.Shared}},projects: {ping: {types: [Shared]}}}}
",
    );
    f.write("ping/proto/ping.proto", "");
    f.write(
        "ping/schema.yaml",
        r"
{version: 3,schema: {project: {name: ping,version: 0.1.0},exported_types: {Ping: {proto: proto/ping.proto,message: ping.Ping}}}}
",
    );
    std::fs::create_dir_all(f.path("ping/src")).unwrap();

    // From the launch directory: its own manifest, not the workspace's.
    let inner = describe(&f.path("ping")).unwrap();
    assert!(matches!(inner.mode(), Mode::PerProject));
    // From a subdirectory with no manifest: the nearest ancestor's, which is still the launch's.
    let nested = describe(&f.path("ping/src")).unwrap();
    assert_eq!(nested.manifest_path(), inner.manifest_path());
    // From the root: the workspace manifest.
    let outer = describe(f.root()).unwrap();
    assert!(matches!(outer.mode(), Mode::Workspace));
    assert_ne!(outer.manifest_path(), inner.manifest_path());
}

#[test]
fn runtime_only_modules_inherit_the_ancestor_catalog() {
    // Given a catalog above a runtime module with deliberately opaque provider data.
    let f = Fixture::new("catalog-inheritance");
    f.write("proto/shared.proto", "");
    f.write(
        "schema.yaml",
        "version: 3\nschema:\n  shared_types:\n    Shared: { proto: proto/shared.proto, message: ws.Shared }\n",
    );
    f.write(
        "modules/worker/main.yaml",
        "version: 3\nproviders: runtime-only\nrun: { provider: remote, bin: worker }\n",
    );
    std::fs::create_dir_all(f.path("modules/worker/src")).unwrap();

    // When resolving from the namespaced leaf.
    let res = describe(&f.path("modules/worker/src")).unwrap();

    // Then the shared catalog, not the provider or leaf directory, owns proto paths.
    assert_eq!(res.manifest_path(), f.path("schema.yaml"));
    assert_eq!(res.types()[0].proto, f.path("proto/shared.proto"));
    assert_eq!(res.types()[0].message, "ws.Shared");
}

#[test]
fn v3_catalog_resolves_types_without_interpreting_runtime_contracts() {
    // Given a v3 catalog beside a malformed runtime manifest.
    let fixture = Fixture::new("v3-catalog");
    fixture.write("proto/state.proto", "");
    fixture.write("main.yaml", "not valid yaml: [");
    fixture.write("schema.yaml",
        "version: 3\nschema:\n  project: {name: app}\n  exported_types:\n    State: {proto: proto/state.proto, message: probe.State}\n");
    // When codegen resolves the app's catalog.
    let resolution = describe(fixture.root()).unwrap();
    // Then catalog-relative type resolution does not require a runtime deployment.
    assert_eq!(
        resolution.types()[0].proto,
        fixture.path("proto/state.proto")
    );
    assert_eq!(resolution.types()[0].message, "probe.State");
}

#[test]
fn main_yaml_catalogs_are_not_discovered_locally_or_in_ancestors() {
    let f = Fixture::new("no-main-fallback");
    let catalog = "version: 3\nschema: { project: { name: old } }\n";
    f.write("main.yaml", catalog);
    f.write("worker/main.yaml", catalog);
    let err = describe_err(&f.path("worker"));
    assert!(err.contains("schema.yaml not found"), "{err}");
}

#[test]
fn dependencies_require_their_own_schema_yaml() {
    let f = Fixture::new("dependency-no-main-fallback");
    f.write(
        "schema.yaml",
        "version: 3\nschema: { project: { name: app }, dependencies: { old: { path: dep } } }\n",
    );
    f.write(
        "dep/main.yaml",
        "version: 3\nschema: { project: { name: old } }\n",
    );
    let err = describe_err(f.root());
    assert!(err.contains("dependency 'old' schema.yaml"), "{err}");
}

/// Inside a fetched checkout the search ends at its root; packages elsewhere, such as
/// registry dependencies, search as before.
#[test]
fn the_search_of_a_package_in_a_checkout_stops_at_its_root() {
    let f = Fixture::new("checkout");
    f.write("schema.yaml", CATALOG);
    f.write("checkout/pkg/src/lib.rs", "");
    f.write("registry/dep/src/lib.rs", "");
    let checkout = f.path("checkout");
    let within = |start: &str| {
        crate::discovery::find_manifest_within(&f.path(start), Some(&checkout))
            .map(|(path, _)| path)
    };
    let error = format!("{:#}", within("checkout/pkg").map(drop).unwrap_err());
    assert!(error.contains("inside the Git checkout"), "{error}");
    // Outside the checkout nothing changes, here upward past the sibling of the checkout.
    assert_eq!(within("registry/dep").unwrap(), f.path("schema.yaml"));
    // The root of the checkout is still searched.
    f.write("checkout/schema.yaml", CATALOG);
    assert_eq!(
        within("checkout/pkg").unwrap(),
        f.path("checkout/schema.yaml")
    );
}

#[cfg(unix)]
#[test]
fn a_catalog_that_links_out_of_the_checkout_is_refused() {
    let f = Fixture::new("checkout-link");
    f.write("other/schema.yaml", CATALOG);
    f.write("checkout/pkg/src/lib.rs", "");
    std::os::unix::fs::symlink(f.path("other/schema.yaml"), f.path("checkout/schema.yaml"))
        .unwrap();
    let found =
        crate::discovery::find_manifest_within(&f.path("checkout/pkg"), Some(&f.path("checkout")));
    let error = format!("{:#}", found.map(drop).unwrap_err());
    assert!(error.contains("leaves the Git checkout"), "{error}");
}

const CATALOG: &str = "version: 3\nschema: {shared_types: {}, projects: {}}\n";

#[cfg(feature = "descriptors")]
#[test]
fn the_source_root_name_is_the_shared_one() {
    assert_eq!(
        crate::discovery::SOURCE_ROOT_ENV,
        reiny_core::SOURCE_ROOT_ENV
    );
}
