//! `reiny check` resolves module schema and validates executable composition roots without building.
//!
//! No proto is compiled (`reiny-build` is used with `default-features = false`). A layout mistake (a
//! hyphenated dependency key, a topic collision, a missing proto) is caught here by `reiny-build`'s
//! validation, early. The output is for people; for CI, branch on the exit code.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

/// Check an explicit manifest, or discover `deployment.yaml` / `main.yaml` / `schema.yaml`
/// upward.
pub(crate) fn check(path: Option<&Path>) -> Result<()> {
    let dir = match path {
        Some(p) => p.to_path_buf(),
        None => std::env::current_dir()?,
    };

    let explicit_manifest = dir.is_file();
    let manifest = nearest_manifest(&dir)?;
    let schema_dir = manifest.parent().context("manifest has no directory")?;
    if manifest
        .file_name()
        .is_some_and(|name| name != "schema.yaml")
    {
        if let Some(plan) = reiny_launch::check_manifest(&manifest)? {
            crate::control::ensure_watchable(plan.engine.as_deref())?;
            let (deployment, executables, resources) = plan.summary();
            result!(
                "deployment: {deployment} ({executables} executable modules, {resources} resources)"
            );
        }
        if explicit_manifest
            || !schema_dir
                .ancestors()
                .any(|dir| dir.join("schema.yaml").is_file())
        {
            return Ok(());
        }
    }
    let resolution = reiny_build::describe(schema_dir)?;

    result!("reiny check — {}", resolution.manifest_path().display());
    result!("mode: {}", resolution.mode().label());
    let schema_crates = resolution.schema_crates();
    if !schema_crates.is_empty() {
        result!("schema crates ({}):", schema_crates.len());
        for c in &schema_crates {
            let part = format!(" [schema.schema_crates.{}]", c.name);
            let deps = if c.depends_on.is_empty() {
                String::new()
            } else {
                format!(" — depends on {}", c.depends_on.join(", "))
            };
            result!("  {}{part}{deps}", c.crate_name);
        }
    }
    if resolution.has_config() {
        result!("config: schema.config present (typed cloudy.config())");
    }

    let services = resolution.services();
    if !services.is_empty() {
        result!();
        result!("services ({}):", services.len());
        let w_name = services.iter().map(|s| s.name.len()).max().unwrap_or(0);
        let w_req = services.iter().map(|s| s.request.len()).max().unwrap_or(0);
        for s in &services {
            result!(
                "  {:<w_name$}  {:<w_req$} ({})  ->  {} ({})",
                s.name,
                s.request,
                s.request_message,
                s.response,
                s.response_message
            );
        }
    }

    let types = resolution.types();
    result!();
    result!("types ({}):", types.len());
    if types.is_empty() {
        result!("  (none)");
        return Ok(());
    }

    // Line the columns up.
    let w_alias = types.iter().map(|t| t.alias.len()).max().unwrap_or(0);
    let w_msg = types.iter().map(|t| t.message.len()).max().unwrap_or(0);
    let w_topic = types.iter().map(|t| t.type_name.len()).max().unwrap_or(0);
    let w_mod = types.iter().map(|t| t.module.len()).max().unwrap_or(0);

    for t in &types {
        let proto = rel_to(resolution.manifest_path(), &t.proto);
        let owner = t
            .owner
            .as_deref()
            .map_or_else(String::new, |o| format!("  ({o})"));
        result!(
            "  {:<w_alias$}  {:<w_msg$}  ->  reiny/v3/<domain>/<namespace>/@out/<port>/{:<w_topic$}  [{:<w_mod$}]  {}{owner}",
            t.alias,
            t.message,
            t.type_name,
            t.module,
            proto.display(),
        );
    }

    Ok(())
}

fn nearest_manifest(path: &Path) -> Result<PathBuf> {
    let path =
        std::fs::canonicalize(path).with_context(|| format!("resolving {}", path.display()))?;
    let start = if path.is_file() {
        return Ok(path);
    } else {
        path.as_path()
    };
    for dir in start.ancestors() {
        if let Some(manifest) = reiny_launch::root_manifest(dir)? {
            return Ok(manifest);
        }
        let catalog = dir.join("schema.yaml");
        if catalog.is_file() {
            return Ok(catalog);
        }
    }
    bail!(
        "no deployment.yaml, main.yaml or schema.yaml found above {}",
        path.display()
    )
}

/// Make a proto path relative to the module directory, for readability.
fn rel_to(manifest_path: &Path, proto: &Path) -> PathBuf {
    let base = manifest_path.parent().unwrap_or(Path::new("."));
    proto
        .strip_prefix(base)
        .map_or_else(|_| proto.to_path_buf(), Path::to_path_buf)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // tests may fail by panicking
mod tests {
    use super::*;

    /// Proto paths are printed relative to the manifest so the table stays readable, but a path from
    /// outside that tree (a dependency's proto, or a schema crate's) has to stay absolute rather than
    /// come out as something that does not exist.
    #[test]
    fn proto_paths_print_relative_to_the_manifest() {
        let manifest = Path::new("/proj/main.yaml");
        assert_eq!(
            rel_to(manifest, Path::new("/proj/proto/ping.proto")),
            Path::new("proto/ping.proto")
        );
        assert_eq!(
            rel_to(manifest, Path::new("/proj/a/b/deep.proto")),
            Path::new("a/b/deep.proto")
        );
        // Outside the manifest's directory: left as it is.
        assert_eq!(
            rel_to(manifest, Path::new("/other/proto/shared.proto")),
            Path::new("/other/proto/shared.proto")
        );
        // A manifest path with no parent falls back to ".", which strips nothing.
        assert_eq!(
            rel_to(Path::new("main.yaml"), Path::new("proto/ping.proto")),
            Path::new("proto/ping.proto")
        );
    }
}
