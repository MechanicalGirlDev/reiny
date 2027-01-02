//! The files of a version 5 deployment: what a root may say, and reading it and the leaves.
//! What it means is decided by the parent module.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use reiny_core::bindings::Leaf;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_yaml::Value;

use super::super::{FailurePolicy, MIGRATION, ModuleError, RestartPolicy, RunKind, invalid};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Root {
    #[serde(rename = "version")]
    pub(super) _version: u32,
    pub(super) deployment: String,
    #[serde(default)]
    pub(super) domain: Option<String>,
    #[serde(default)]
    pub(super) engine: Option<String>,
    #[serde(default)]
    pub(super) engine_config: Option<PathBuf>,
    #[serde(default)]
    pub(super) providers: BTreeMap<String, Provider>,
    #[serde(default)]
    pub(super) hosts: BTreeMap<String, Host>,
    pub(super) modules: BTreeMap<String, Call>,
}

/// A definition made of calls, closed on its inputs.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Composite {
    #[serde(rename = "version")]
    _version: u32,
    pub(super) modules: BTreeMap<String, Call>,
    #[serde(default)]
    pub(super) out: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Provider {
    #[serde(default)]
    pub(super) bin_dir: Option<PathBuf>,
    #[serde(default)]
    pub(super) cargo: Option<Cargo>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cargo {
    #[serde(default)]
    pub(super) profile: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Host {
    pub(super) bin: String,
    #[serde(default)]
    pub(super) provider: Option<String>,
    #[serde(default)]
    pub(super) engine_config: Option<PathBuf>,
    #[serde(default)]
    pub(super) on_failure: Option<FailurePolicy>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Call {
    pub(super) source: Value,
    #[serde(default)]
    pub(super) r#in: BTreeMap<String, Value>,
    #[serde(default)]
    pub(super) provider: Option<String>,
    #[serde(default)]
    pub(super) host: Option<String>,
    #[serde(default)]
    pub(super) restart: Option<RestartPolicy>,
    #[serde(default)]
    pub(super) on_failure: Option<FailurePolicy>,
    #[serde(default)]
    pub(super) kind: Option<RunKind>,
    #[serde(default)]
    pub(super) config: Option<PathBuf>,
    #[serde(default)]
    pub(super) config_assets: Option<Vec<PathBuf>>,
    #[serde(default)]
    pub(super) args: Option<Vec<String>>,
    #[serde(default)]
    pub(super) engine_config: Option<PathBuf>,
    #[serde(default)]
    pub(super) undeclared_topics: Option<Open>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Open {
    Open,
}

fn parse_error(path: &Path) -> impl Fn(serde_yaml::Error) -> ModuleError {
    |source| ModuleError::Yaml {
        path: path.to_path_buf(),
        source,
    }
}

/// What an older definition says about running it, which version 5 reads from the root.
fn moved_to_the_root(value: &Value) -> Option<String> {
    let calls = value.get("modules").and_then(Value::as_mapping);
    let said: Vec<&Value> = ["run", "component"]
        .iter()
        .filter_map(|key| value.get(*key))
        .chain(calls.into_iter().flat_map(serde_yaml::Mapping::values))
        .collect();
    let keys: Vec<String> = [
        "provider",
        "providers",
        "kind",
        "restart",
        "on_failure",
        "config",
        "config_assets",
        "args",
    ]
    .iter()
    .filter(|key| said.iter().any(|said| said.get(**key).is_some()))
    .map(|key| format!("`{key}`"))
    .collect();
    (!keys.is_empty()).then(|| keys.join(", "))
}

/// The file as data, refused if it is of an older version, and its text. `old` says what to
/// write in such a file instead.
fn read(path: &Path, old: &str, definition: bool) -> Result<(Value, String), ModuleError> {
    /// A composite is rewritten otherwise than a leaf.
    const COMPOSITE: &str = "keep `modules` with only `source` and `in: {port: child.port}` in \
                             each call, and forward outputs as `out: {port: child.port}`; a \
                             composite has no `impl` and no `in` of its own";
    let text = std::fs::read_to_string(path).map_err(|source| ModuleError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    // Reading a `Value` first also rejects a key written twice.
    let value: Value = serde_yaml::from_str(&text).map_err(parse_error(path))?;
    match value.get("version").and_then(Value::as_u64) {
        Some(5) => match valueless(&value) {
            // Read as left out, `on_failure: ~` would drop what its author meant to say.
            Some(key) => Err(invalid(
                path.display().to_string(),
                format!("`{key}` has no value: write one or leave the key out"),
            )),
            None => Ok((value, text)),
        },
        Some(version @ (3 | 4)) => {
            let old = if definition && value.get("modules").is_some() {
                COMPOSITE
            } else {
                old
            };
            let moved = moved_to_the_root(&value)
                .filter(|_| definition)
                .map_or_else(String::new, |keys| {
                    format!(
                        "; move {keys} to the call in the root, or they are lost: a \
                         definition does not say them, and a call inside a composite cannot \
                         carry them"
                    )
                });
            Err(invalid(
                path.display().to_string(),
                format!(
                    "this file is version {version}, and this release reads version 5: write \
                     `version: 5` and {old}{moved}; see {MIGRATION}"
                ),
            ))
        }
        _ => Err(invalid(path.display().to_string(), "write `version: 5`")),
    }
}

/// The first key, or list entry, that is written without a value.
fn valueless(value: &Value) -> Option<String> {
    let below = |key: &str, value: &Value| {
        if value.is_null() {
            return Some(key.to_owned());
        }
        valueless(value).map(|rest| format!("{key}.{rest}"))
    };
    match value {
        Value::Mapping(map) => map
            .iter()
            .find_map(|(key, value)| below(key.as_str().unwrap_or("?"), value)),
        Value::Sequence(entries) => entries
            .iter()
            .enumerate()
            .find_map(|(index, value)| below(&index.to_string(), value)),
        _ => None,
    }
}

fn typed<T: DeserializeOwned>(path: &Path, text: &str) -> Result<T, ModuleError> {
    serde_yaml::from_str(text).map_err(parse_error(path))
}

pub(super) fn read_root(path: &Path) -> Result<Root, ModuleError> {
    let (value, text) = read(
        path,
        "move `run`, `in` and `out` to the leaf of each module",
        false,
    )?;
    let file = path.display().to_string();
    if value.get("deployment").is_none() {
        return Err(invalid(file, "a root needs `deployment:`"));
    }
    if let Some(key) = ["impl", "in", "out"]
        .into_iter()
        .find(|key| value.get(*key).is_some())
    {
        return Err(invalid(
            file,
            format!(
                "a root has no `{key}`: a root and a leaf are two files, so write it in the \
                 main.yaml of a directory that `modules` calls"
            ),
        ));
    }
    typed(path, &text)
}

/// What the `main.yaml` of a `source` is.
pub(super) enum Definition {
    Leaf(Leaf),
    Composite(Composite),
}

pub(super) fn read_definition(path: &Path) -> Result<Definition, ModuleError> {
    let (value, text) = read(
        path,
        "`impl: {bin: ...}` or `impl: {component: ..., revision: ...}` in place of `run` or \
         `component`, with `in` and `out` as before but without `kind`",
        true,
    )?;
    let file = path.display().to_string();
    if value.get("deployment").is_some() {
        return Err(invalid(
            file,
            "this is a root; a `source` is a directory with a leaf or a composite",
        ));
    }
    if value.get("modules").is_none() {
        return typed(path, &text).map(Definition::Leaf);
    }
    if let Some(key) = ["impl", "in"]
        .into_iter()
        .find(|key| value.get(*key).is_some())
    {
        return Err(invalid(
            file,
            format!(
                "a composite, which has `modules`, has no `{key}`: connect its modules to \
                 each other and forward their outputs with `out`"
            ),
        ));
    }
    typed(path, &text).map(Definition::Composite)
}

pub(super) fn declares_deployment(path: &Path) -> Result<bool, ModuleError> {
    let text = std::fs::read_to_string(path).map_err(|source| ModuleError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let value: Value = serde_yaml::from_str(&text).map_err(parse_error(path))?;
    Ok(value.get("deployment").is_some())
}
