//! Typed ports from the version 5 leaves of the package being compiled.
//!
//! The grammar of a leaf is `reiny_core::bindings::Leaf`; only finding the files and
//! writing Rust are done here.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use heck::ToSnakeCase;
use reiny_core::bindings::{Leaf, LeafImpl, PortKind};
use serde::Deserialize;

use super::ports::port_type_path;
use super::{RUST_KEYWORDS, Resolution, parse_yaml, rerun_if_changed};
use crate::discovery::{keep_in_checkout, source_root};

/// `[package.metadata.reiny]`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    leaves: Option<Vec<PathBuf>>,
}

/// The leaves of the package: those listed in `Cargo.toml`, else a `main.yaml` with `impl`.
pub(super) fn find_leaves(package_dir: &Path) -> Result<Vec<(PathBuf, Leaf)>> {
    find_leaves_within(package_dir, source_root().as_deref())
}

/// [`find_leaves`] for a build from the Git checkout at `checkout`, if any: what a package
/// inside it names as a leaf stays inside.
fn find_leaves_within(package_dir: &Path, checkout: Option<&Path>) -> Result<Vec<(PathBuf, Leaf)>> {
    if let Some(listed) = listed_leaves(package_dir)? {
        return listed
            .into_iter()
            .map(|path| {
                let path = package_dir.join(path);
                keep_in_checkout(checkout, package_dir, &path)?;
                read_leaf(path)
            })
            .collect();
    }
    let path = package_dir.join("main.yaml");
    // Watching a file that is not there would rebuild the package every time.
    if !path.is_file() {
        return Ok(Vec::new());
    }
    rerun_if_changed(&path);
    keep_in_checkout(checkout, package_dir, &path)?;
    // `main.yaml` is also the name of a root and of older manifests, which codegen
    // never read, so one without `impl` is left alone.
    let text = std::fs::read_to_string(&path);
    // A mistake in a leaf must not make its ports vanish with only a warning.
    let says_impl = text
        .as_ref()
        .is_ok_and(|text| text.lines().any(|line| line.starts_with("impl:")));
    let value = text
        .map_err(anyhow::Error::from)
        .and_then(|text| Ok(serde_yaml::from_str::<serde_yaml::Value>(&text)?));
    match value {
        Ok(value) if value.get("impl").is_some() => Ok(vec![read_leaf(path)?]),
        Ok(_) => Ok(Vec::new()),
        Err(_) if says_impl => Ok(vec![read_leaf(path)?]),
        Err(error) => {
            println!(
                "cargo:warning=reiny: {} is not read, so it gives no typed ports: {error:#}",
                path.display()
            );
            Ok(Vec::new())
        }
    }
}

fn listed_leaves(package_dir: &Path) -> Result<Option<Vec<PathBuf>>> {
    let path = package_dir.join("Cargo.toml");
    if !path.is_file() {
        return Ok(None);
    }
    rerun_if_changed(&path);
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    let manifest: toml::Table =
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
    let Some(metadata) = manifest
        .get("package")
        .and_then(|package| package.get("metadata"))
        .and_then(|metadata| metadata.get("reiny"))
    else {
        return Ok(None);
    };
    let metadata: Metadata = metadata
        .clone()
        .try_into()
        .with_context(|| format!("{}: [package.metadata.reiny]", path.display()))?;
    Ok(metadata.leaves)
}

fn read_leaf(path: PathBuf) -> Result<(PathBuf, Leaf)> {
    rerun_if_changed(&path);
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
    let leaf = parse_yaml(&text).with_context(|| format!("parsing {}", path.display()))?;
    Ok((path, leaf))
}

/// `pub mod ports`, or nothing for a package without leaves.
pub(super) fn render(
    leaves: &[(PathBuf, Leaf)],
    resolution: &Resolution,
) -> Result<Option<String>> {
    let mut modules: BTreeMap<String, (&Path, String)> = BTreeMap::new();
    for (path, leaf) in leaves {
        let (name, revision) = match &leaf.implementation {
            LeafImpl::Bin { bin, .. } => (bin, None),
            LeafImpl::Component {
                component,
                revision,
            } => (component, Some(revision)),
        };
        let module = ident(name).with_context(|| format!("{}: impl", path.display()))?;
        let body =
            render_leaf(leaf, revision, resolution).with_context(|| path.display().to_string())?;
        if let Some((other, _)) = modules.insert(module.clone(), (path, body)) {
            bail!(
                "{} and {} both become `ports::{module}`; list only one leaf of a name",
                other.display(),
                path.display()
            );
        }
    }
    if modules.is_empty() {
        return Ok(None);
    }
    let mut out = String::from(
        "\n/// Typed ports of this package's leaves.\n\
         #[allow(dead_code, unreachable_pub, missing_docs, clippy::all, clippy::pedantic)]\n\
         pub mod ports {\n",
    );
    for (module, (_, body)) in modules {
        write!(out, "    pub mod {module} {{\n{body}    }}\n")?;
    }
    out.push_str("}\n");
    Ok(Some(out))
}

fn render_leaf(leaf: &Leaf, revision: Option<&String>, resolution: &Resolution) -> Result<String> {
    // From `ports::<name>::input` to the root of the generated code.
    let type_path = |fqn: &str| {
        port_type_path(resolution, fqn).map(|path| format!("super::super::super::{path}"))
    };
    let mut out = String::new();
    if let Some(revision) = revision {
        writeln!(out, "        pub const REVISION: &str = {revision:?};")?;
    }
    for (module, ports, stream, stream_type, rpc, rpc_type) in [
        (
            "input",
            &leaf.inputs,
            "input",
            "Subscriber",
            "rpc_client",
            "RpcClient",
        ),
        (
            "output",
            &leaf.outputs,
            "output",
            "Publisher",
            "rpc_server",
            "RpcServer",
        ),
    ] {
        writeln!(out, "        pub mod {module} {{")?;
        let mut functions: BTreeMap<String, &str> = BTreeMap::new();
        for (name, port) in ports {
            let function = ident(name).with_context(|| format!("port `{name}`"))?;
            if let Some(other) = functions.insert(function.clone(), name) {
                bail!("ports `{other}` and `{name}` both become the function `{function}`");
            }
            let ty = type_path(&port.type_name).with_context(|| format!("port `{name}`"))?;
            let (method, handle, check) = if port.kind == PortKind::Rpc {
                let response = port.response.as_deref().unwrap_or_default();
                let response =
                    type_path(response).with_context(|| format!("port `{name}`: response"))?;
                let check = format!(
                    "                fn leaf_response_matches_service<S: ::reiny::Service<Response = {response}>>() {{}}\n\
                     \x20               leaf_response_matches_service::<{ty}>();\n"
                );
                (rpc, rpc_type, check)
            } else {
                (stream, stream_type, String::new())
            };
            write!(
                out,
                "            pub fn {function}<H: ::reiny::PortHost>(h: &H) -> ::reiny::Result<::reiny::{handle}<{ty}>> {{\n\
                 {check}\x20               h.{method}({name:?})\n\
                 \x20           }}\n"
            )?;
        }
        out.push_str("        }\n");
    }
    Ok(out)
}

/// A YAML name as the identifier of a generated module or function.
fn ident(name: &str) -> Result<String> {
    let snake = name.to_snake_case();
    // These cannot be raw identifiers either.
    if matches!(snake.as_str(), "" | "_" | "self" | "super" | "crate")
        || snake.starts_with(|first: char| first.is_ascii_digit())
    {
        bail!("`{name}` cannot be a Rust name; rename it");
    }
    Ok(
        if RUST_KEYWORDS.contains(&snake.as_str()) || snake == "gen" {
            format!("r#{snake}")
        } else {
            snake
        },
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
