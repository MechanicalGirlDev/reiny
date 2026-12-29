//! Build-script protobuf compilation and Cargo schema metadata.

use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::leaf_ports;
use super::names::rust_path;
use super::{
    Entry, Mode, Resolution, fingerprint, render_consumer, render_generated, rerun_if_changed,
    resolve_for, service_impls,
};

/// Called from `build.rs`. Reads schema.yaml, compiles the protos and puts the output in `$OUT_DIR`.
///
/// Needs the `compile` feature (on by default). For introspection that does not want prost pulled in —
/// as in `reiny check` — use [`describe`](crate::describe) directly.
pub fn compile() -> Result<()> {
    compile_with(|_| {})
}

/// The same as [`compile`], but with access to the `prost_build::Config` just before prost gets it.
///
/// An escape hatch so reiny does not block off prost's knobs: `type_attribute` to derive serde on wire
/// types, `file_descriptor_set_path` for dynamic decoding through `prost-reflect`, `bytes()` /
/// `btree_map` / `boxed` … none of which needs a dedicated API on reiny's side.
///
/// ```no_run
/// // build.rs
/// reiny_build::compile_with(|c| {
///     c.type_attribute(".", "#[derive(serde::Serialize, serde::Deserialize)]");
/// })
/// .expect("reiny codegen");
/// ```
///
/// `out_dir` / `include_file` are what reiny assembles its output with, so overriding them from the
/// closure only breaks the fit with that output (leave them alone).
pub fn compile_with(customize: impl FnOnce(&mut prost_build::Config)) -> Result<()> {
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").context("CARGO_MANIFEST_DIR not set")?);
    let out_dir = PathBuf::from(env::var("OUT_DIR").context("OUT_DIR not set")?);
    let pkg_name = env::var("CARGO_PKG_NAME").context("CARGO_PKG_NAME not set")?;

    let resolution = resolve_for(&manifest_dir, &pkg_name)?;
    report_verbose(&resolution);

    // A schema-consuming launch recompiles no protos and merely re-exports the schema crates.
    // Everything else compiles its share of the protos and emits the full output.
    let mut generated = if let Mode::SchemaConsumer { crate_idents } = &resolution.mode {
        render_consumer(crate_idents)
    } else {
        let plan = compile_plan(&resolution)?;
        let fds = compile_protos(&plan, &out_dir, customize)?;
        rerun_on_imports(&plan, &fds);
        let fingerprint_names = plan
            .entries
            .iter()
            .map(|entry| entry.fq_name())
            .collect::<Vec<_>>();
        let scan = scan_descriptors(&fds, &plan.own_names, &fingerprint_names)?;
        if let Some(meta) = &plan.emit_meta {
            emit_schema_metadata(meta, &scan.fqns)?;
        }
        render_generated(
            &plan.entries,
            resolution.config.as_ref(),
            &scan.fingerprints,
            &service_impls(&resolution, &plan.entries),
        )?
    };

    let leaves = leaf_ports::find_leaves(&manifest_dir)?;
    if let Some(ports) = leaf_ports::render(&leaves, &resolution)? {
        generated.push_str(&ports);
    }

    let generated_path = out_dir.join("reiny_generated.rs");
    std::fs::write(&generated_path, generated)
        .with_context(|| format!("writing {}", generated_path.display()))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// The compile plan (built only with the compile feature; CLI introspection does not use it)
// ---------------------------------------------------------------------------

/// "What this package compiles and what it merely references", gathered into one place.
/// For a workspace / per-project it simply holds everything; only while building
/// one `[schema_crates.<name>]` part is it narrowed to our share, with `externs` filled in.
pub(super) struct CompilePlan<'a> {
    /// The types to emit (when building a part, only the ones we own).
    pub(super) entries: Vec<&'a Entry>,
    /// The protos handed to prost.
    pub(super) protos: Vec<PathBuf>,
    /// protoc's include directories.
    includes: Vec<PathBuf>,
    /// `(".hs.Vector3", "::myapp_proto_geometry::__pb::hs::Vector3")`.
    /// With these, prost **does not generate** the type and only rewrites the reference.
    externs: Vec<(String, String)>,
    /// Our own file names as they appear in the descriptor. Empty means "all of it is ours".
    pub(super) own_names: Vec<String>,
    /// `Some` when `links` metadata is emitted (= other schema crates may reference us).
    emit_meta: Option<PartMeta>,
}

/// What a schema part hands downstream.
struct PartMeta {
    crate_name: String,
    include: PathBuf,
}

pub(super) fn compile_plan(resolution: &Resolution) -> Result<CompilePlan<'_>> {
    let part_name = match &resolution.mode {
        Mode::Schema { part } => part.clone(),
        _ => None,
    };

    let Some(part_name) = part_name else {
        // Workspace / per-project: compile the catalog ourselves.
        let mut protos: Vec<PathBuf> = Vec::new();
        let mut includes: Vec<PathBuf> = Vec::new();
        for e in &resolution.entries {
            if !protos.contains(&e.proto) {
                protos.push(e.proto.clone());
            }
            if let Some(parent) = e.proto.parent()
                && !includes.contains(&parent.to_path_buf())
            {
                includes.push(parent.to_path_buf());
            }
        }
        return Ok(CompilePlan {
            entries: resolution.entries.iter().collect(),
            protos,
            includes,
            externs: Vec::new(),
            own_names: Vec::new(),
            emit_meta: None,
        });
    };

    let part = resolution
        .schema_parts
        .iter()
        .find(|p| p.name == part_name)
        .with_context(|| format!("[schema_crates.{part_name}] not found"))?;
    let protos = part.protos.clone();

    // Make the common ancestor of our protos the single include. The file names in the descriptor
    // follow from it too, so it must be the very include handed downstream.
    let root = common_ancestor(&protos).with_context(|| {
        format!("the protos of [schema_crates.{part_name}] have no common parent")
    })?;
    let own_names = protos
        .iter()
        .map(|p| {
            p.strip_prefix(&root).map_or_else(
                |_| p.to_string_lossy().into_owned(),
                |r| r.to_string_lossy().replace('\\', "/"),
            )
        })
        .collect();

    let mut includes = vec![root.clone()];
    let mut externs = Vec::new();
    for dep_name in &part.depends_on {
        let dep = resolution
            .schema_parts
            .iter()
            .find(|p| p.name == *dep_name)
            .with_context(|| format!("[schema_crates.{dep_name}] not found"))?;
        let (include, types) = read_dep_metadata(&dep.crate_name)?;
        if !includes.contains(&include) {
            includes.push(include);
        }
        let ident = dep.crate_ident();
        for fqn in types {
            let mut modules: Vec<&str> = fqn.split('.').collect();
            let message = modules.pop().unwrap_or_default();
            let rust = format!("::{ident}::__pb::{}", rust_path(modules, message));
            externs.push((format!(".{fqn}"), rust));
        }
    }

    let entries = resolution
        .entries
        .iter()
        .filter(|e| e.owner.as_deref() == Some(part_name.as_str()))
        .collect();

    Ok(CompilePlan {
        entries,
        protos,
        includes,
        externs,
        own_names,
        emit_meta: Some(PartMeta {
            crate_name: part.crate_name.clone(),
            include: root,
        }),
    })
}

/// The common parent directory of the given files.
fn common_ancestor(paths: &[PathBuf]) -> Option<PathBuf> {
    let mut iter = paths.iter().map(|p| p.parent().map(Path::to_path_buf));
    let mut acc = iter.next()??;
    for next in iter {
        let next = next?;
        while !next.starts_with(&acc) {
            acc = acc.parent()?.to_path_buf();
        }
    }
    Some(acc)
}

/// The name mangling cargo uses for `DEP_<LINKS>_<KEY>` (upcase, non-alphanumerics to `_`).
fn envify(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Read the include directory and FQN list a dependency schema crate handed over through `links`.
///
/// cargo only passes on metadata emitted by a **direct** dependency's build script, so not getting it
/// here usually means either "it is not a Cargo dependency" or "it does not declare `links`".
fn read_dep_metadata(dep_crate: &str) -> Result<(PathBuf, Vec<String>)> {
    let key = envify(dep_crate);
    let include = env::var(format!("DEP_{key}_PROTO_INCLUDE"));
    let types = env::var(format!("DEP_{key}_PROTO_TYPES"));
    let (Ok(include), Ok(types)) = (include, types) else {
        bail!(
            "metadata of schema crate `{dep_crate}` (DEP_{key}_PROTO_INCLUDE / _PROTO_TYPES) \
             not found. Check both: (1) `{dep_crate}` is a direct entry in this crate's [dependencies], \
             (2) the Cargo.toml of `{dep_crate}` has `links = \"{dep_crate}\"` \
             (cargo passes metadata to direct dependents only)"
        );
    };
    let types = types
        .split(',')
        .filter(|t| !t.is_empty())
        .map(ToString::to_string)
        .collect();
    Ok((PathBuf::from(include), types))
}

/// Hand our own include directory and the FQNs we define downstream.
/// Without `links` cargo distributes none of it, so make that noticeable on the spot.
fn emit_schema_metadata(meta: &PartMeta, fqns: &[String]) -> Result<()> {
    // Re-run the check below the moment links is added or removed. reiny-build states its own
    // rerun-if-changed, so without this a fixed Cargo.toml would not re-run the build script.
    println!("cargo:rerun-if-env-changed=CARGO_MANIFEST_LINKS");
    let want = envify(&meta.crate_name);
    match env::var("CARGO_MANIFEST_LINKS") {
        Ok(links) if envify(&links) == want => {}
        Ok(links) => bail!(
            "`links` in the Cargo.toml of `{}` is `{links}`. reiny reads DEP_{want}_* on the \
             dependent side, so set `links = \"{}\"`",
            meta.crate_name,
            meta.crate_name
        ),
        Err(_) => bail!(
            "schema crate `{}` needs `links = \"{}\"` in its Cargo.toml. \
             Without it cargo cannot pass the proto include path and type list to dependents \
             (reiny cannot edit Cargo.toml, so add this one line by hand)",
            meta.crate_name,
            meta.crate_name
        ),
    }
    println!("cargo:proto_include={}", meta.include.display());
    println!("cargo:proto_types={}", fqns.join(","));
    Ok(())
}

// ---------------------------------------------------------------------------
// Proto compilation and walking the descriptor
// ---------------------------------------------------------------------------

pub(super) fn compile_protos(
    plan: &CompilePlan<'_>,
    out_dir: &Path,
    customize: impl FnOnce(&mut prost_build::Config),
) -> Result<prost_types::FileDescriptorSet> {
    let protos: Vec<_> = plan.protos.iter().map(|path| protoc_path(path)).collect();
    let includes: Vec<_> = plan.includes.iter().map(|path| protoc_path(path)).collect();

    let descriptor_path = out_dir.join("reiny_descriptors.bin");
    // protoc refuses to run without input. A catalog that declares no types of its own yet
    // still builds, with nothing generated and an empty descriptor set.
    if protos.is_empty() {
        for path in [&descriptor_path, &out_dir.join("reiny_protos.rs")] {
            std::fs::write(path, "").with_context(|| format!("writing {}", path.display()))?;
        }
        return Ok(prost_types::FileDescriptorSet::default());
    }
    let mut config = prost_build::Config::new();
    config
        .out_dir(out_dir)
        // Bundle every package into one file so it can be included as nested pub mods.
        .include_file("reiny_protos.rs")
        // Both the type → fingerprint (MessageType::SCHEMA_FINGERPRINT) and the FQN list handed downstream come from here.
        .file_descriptor_set_path(protoc_path(&descriptor_path));
    // Types owned by another schema crate get "the reference rewritten, nothing generated".
    // That is the mechanism keeping a leaf type from being generated twice across the split.
    for (proto_path, rust_path) in &plan.externs {
        config.extern_path(proto_path.clone(), rust_path.clone());
    }
    // Generated types come from prost-derive and refer to `::prost`, so the downstream crate needs a
    // `prost` dependency (the same assumption prost / tonic make). prost_path only changes the derive
    // call; the `::prost` inside the expansion stays, so keep the default and let downstream carry prost.

    // Use the bundled binary unless protoc was supplied from outside (so no external install is needed).
    // Put it on the config rather than the process-global `env::set_var("PROTOC")` — a build script is
    // single-threaded, but not rewriting someone else's process environment is better where possible.
    println!("cargo:rerun-if-env-changed=PROTOC");
    if env::var_os("PROTOC").is_none()
        && let Ok(protoc) = protoc_bin_vendored::protoc_bin_path()
    {
        config.protoc_executable(protoc);
    }

    // The caller's customization is applied **after** reiny's defaults (so it can override them).
    customize(&mut config);

    config
        .compile_protos(&protos, &includes)
        .context("prost: compiling protos")?;

    let bytes = std::fs::read(&descriptor_path)
        .with_context(|| format!("reading {}", descriptor_path.display()))?;
    <prost_types::FileDescriptorSet as prost::Message>::decode(bytes.as_slice())
        .context("decoding the descriptor set prost just wrote")
}

/// The catalog names only some files; an edit to anything they import changes the
/// generated types too. protoc's own well-known files are not under our includes.
fn rerun_on_imports(plan: &CompilePlan<'_>, fds: &prost_types::FileDescriptorSet) {
    for file in &fds.file {
        let found = plan
            .includes
            .iter()
            .map(|include| include.join(file.name()));
        if let Some(path) = found.into_iter().find(|path| path.is_file()) {
            rerun_if_changed(&path);
        }
    }
}

/// Native protoc does not resolve Windows verbatim paths, unlike Rust's filesystem API.
fn protoc_path(path: &Path) -> PathBuf {
    use std::path::{Component, Prefix};
    let mut components = path.components();
    let Some(Component::Prefix(prefix)) = components.next() else {
        return path.to_path_buf();
    };
    let mut native = match prefix.kind() {
        Prefix::VerbatimDisk(drive) => PathBuf::from(format!("{}:\\", char::from(drive))),
        Prefix::VerbatimUNC(server, share) => {
            let mut root = PathBuf::from(r"\\");
            root.push(server);
            root.push(share);
            root
        }
        _ => return path.to_path_buf(),
    };
    for component in components {
        if component != Component::RootDir {
            native.push(component.as_os_str());
        }
    }
    native
}

/// Pull "the FQNs we define" and "type → schema fingerprint" out of a descriptor set.
pub(super) struct DescriptorScan {
    /// The FQNs of the messages / enums our own files define (in declaration order).
    fqns: Vec<String>,
    /// Message FQN → fingerprint.
    pub(super) fingerprints: BTreeMap<String, u64>,
}

/// Collect the FQNs of the files listed in `own_names` as "ours" (empty means all of them are ours).
/// Fingerprint only generated catalog entries: other definitions may use unsupported features
/// without participating in a generated message's reachable schema.
pub(super) fn scan_descriptors(
    fds: &prost_types::FileDescriptorSet,
    own_names: &[String],
    fingerprint_names: &[String],
) -> Result<DescriptorScan> {
    let index = fingerprint::Index::new(fds)?;
    let mut scan = DescriptorScan {
        fqns: Vec::new(),
        fingerprints: BTreeMap::new(),
    };
    for file in &fds.file {
        let mine = own_names.is_empty() || own_names.iter().any(|n| n == file.name());
        let prefix = if file.package().is_empty() {
            String::new()
        } else {
            format!("{}.", file.package())
        };
        for msg in &file.message_type {
            walk_message(msg, &prefix, mine, &mut scan);
        }
        for en in &file.enum_type {
            let fq = format!("{prefix}{}", en.name());
            if mine {
                scan.fqns.push(fq);
            }
        }
    }
    for name in fingerprint_names {
        scan.fingerprints.insert(
            name.clone(),
            index
                .message(name)?
                .with_context(|| format!("missing schema fingerprint for message {name}"))?,
        );
    }
    Ok(scan)
}

fn walk_message(
    msg: &prost_types::DescriptorProto,
    prefix: &str,
    mine: bool,
    scan: &mut DescriptorScan,
) {
    let fq = format!("{prefix}{}", msg.name());
    if mine {
        scan.fqns.push(fq.clone());
    }

    let nested_prefix = format!("{fq}.");
    for nested in &msg.nested_type {
        // A map field's synthesized type (`FooEntry`) is invisible downstream, so do not count it.
        if nested
            .options
            .as_ref()
            .is_some_and(prost_types::MessageOptions::map_entry)
        {
            continue;
        }
        walk_message(nested, &nested_prefix, mine, scan);
    }
    for en in &msg.enum_type {
        if mine {
            scan.fqns.push(format!("{nested_prefix}{}", en.name()));
        }
    }
}

// ---------------------------------------------------------------------------
// Diagnostics (REINY_VERBOSE=1 prints the resolution to cargo:warning)
// ---------------------------------------------------------------------------

/// When `REINY_VERBOSE` is set, print the resolved mode, the type → topic table and the protos to be
/// compiled through `cargo:warning=`. For checking ownership and transitive imports (silent by default).
fn report_verbose(res: &Resolution) {
    println!("cargo:rerun-if-env-changed=REINY_VERBOSE");
    if env::var_os("REINY_VERBOSE").is_none() {
        return;
    }
    let warn = |s: &str| println!("cargo:warning=reiny: {s}");
    warn(&format!(
        "mode = {} ({})",
        res.mode.label(),
        res.manifest_path.display()
    ));
    if let Mode::SchemaConsumer { crate_idents } = &res.mode {
        warn(&format!(
            "consumes schema crate(s) `{}` (no proto recompiled; {} type(s) re-exported)",
            crate_idents.join("`, `"),
            res.entries.len()
        ));
    }
    for part in res.schema_crates() {
        let label = &part.name;
        let deps = if part.depends_on.is_empty() {
            String::new()
        } else {
            format!(" depends on {}", part.depends_on.join(", "))
        };
        warn(&format!("schema [{label}] = {}{deps}", part.crate_name));
    }
    for t in res.types() {
        warn(&format!(
            "type {} = {} -> topic reiny/<domain>/<id>/{} [{}]{}",
            t.alias,
            t.message,
            t.type_name,
            t.module,
            t.owner
                .as_deref()
                .map_or_else(String::new, |o| format!(" owned by [schema_crates.{o}]"))
        ));
    }
    for s in res.services() {
        warn(&format!(
            "service {} = {} ({}) -> {} ({})",
            s.name, s.request, s.request_message, s.response, s.response_message
        ));
    }
    // The deduplicated protos to compile (prost pulls the transitive imports separately).
    let mut protos: Vec<&Path> = res.entries.iter().map(|e| e.proto.as_path()).collect();
    protos.sort_unstable();
    protos.dedup();
    if matches!(res.mode, Mode::SchemaConsumer { .. }) {
        warn("compiles 0 proto (shared via schema crate)");
    } else {
        for p in protos {
            warn(&format!("compiles {}", p.display()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envify_matches_cargo_dep_env_naming() {
        assert_eq!(envify("myapp-proto-geometry"), "MYAPP_PROTO_GEOMETRY");
        // The hyphen and underscore spellings mangle to the same env name, so links may use either.
        assert_eq!(envify("myapp_proto_geometry"), "MYAPP_PROTO_GEOMETRY");
    }

    #[test]
    fn common_ancestor_of_sibling_protos() {
        let paths = vec![
            PathBuf::from("/x/proto/geometry/a.proto"),
            PathBuf::from("/x/proto/geometry/b.proto"),
        ];
        assert_eq!(
            common_ancestor(&paths),
            Some(PathBuf::from("/x/proto/geometry"))
        );
        let paths = vec![
            PathBuf::from("/x/proto/a/one.proto"),
            PathBuf::from("/x/proto/b/two.proto"),
        ];
        assert_eq!(common_ancestor(&paths), Some(PathBuf::from("/x/proto")));
    }

    #[cfg(windows)]
    #[test]
    fn canonical_module_paths_compile_with_native_protoc() -> Result<()> {
        use crate::manifest_tests::Fixture;

        let fixture = Fixture::new("verbatim-protoc");
        fixture.write(
            "proto/pulse.proto",
            "syntax = \"proto3\"; package fixture; message Pulse { uint64 value = 1; }\n",
        );
        let proto_dir = fixture.path("proto");
        let out_dir = fixture.path("out");
        std::fs::create_dir_all(&out_dir)?;
        let plan = CompilePlan {
            entries: Vec::new(),
            protos: vec![std::fs::canonicalize(fixture.path("proto/pulse.proto"))?],
            includes: vec![std::fs::canonicalize(&proto_dir)?],
            externs: Vec::new(),
            own_names: Vec::new(),
            emit_meta: None,
        };
        let descriptor = compile_protos(&plan, &out_dir, |_| {})?;
        assert!(
            descriptor
                .file
                .iter()
                .any(|file| file.package.as_deref() == Some("fixture"))
        );
        Ok(())
    }
}
