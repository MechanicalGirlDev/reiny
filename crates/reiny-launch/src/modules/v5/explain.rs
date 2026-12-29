//! Where a check that all versions share has failed, said in the words of version 5: the
//! file, the key and what to write instead.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::modules::bindings::{ALIASED, ONE_ENDPOINT, REPLAY_LAST};
use crate::modules::connect::FAN_IN_TWICE;
use crate::modules::placement::{MIXED, UNUSED_HOST};
use crate::modules::{ModuleError, invalid};

/// `files` holds the file that defines each instance.
pub(super) fn explain(
    error: ModuleError,
    files: &BTreeMap<String, PathBuf>,
    root: &Path,
) -> ModuleError {
    let (at, message) = match &error {
        ModuleError::Invalid { module, message } => (module.clone(), message.clone()),
        ModuleError::Reference {
            module,
            reference,
            message,
        } => (
            module.clone(),
            format!(
                "reference '{reference}': {message}; write child.port, with a call of this \
                 file's `modules` and one of its outputs"
            ),
        ),
        ModuleError::TypeMismatch {
            port,
            expected,
            actual,
        } => (
            port.clone(),
            format!(
                "expected {expected}, found {actual}; connect a port of the same type, kind \
                 and response"
            ),
        ),
        _ => return error,
    };
    let cure = match message.as_str() {
        ALIASED => "; name each publisher once",
        ONE_ENDPOINT => "; connect one source, not a list",
        REPLAY_LAST => "; add `retention: last` to that output, or remove `replay`",
        FAN_IN_TWICE => "; name each source once",
        MIXED => "; make the deployment all binaries or all components",
        UNUSED_HOST => "; name it in the `host` of a component, or remove it from `hosts`",
        _ => "",
    };
    let (file, key) = located(&at, files, root);
    let key = key.map_or_else(String::new, |key| format!("{key}: "));
    invalid(file.display().to_string(), format!("{key}{message}{cure}"))
}

/// The file and key that wrote the port or instance `at`.
fn located<'a>(
    at: &str,
    files: &'a BTreeMap<String, PathBuf>,
    root: &'a Path,
) -> (&'a Path, Option<String>) {
    let file = |namespace: &str| files.get(namespace).map_or(root, PathBuf::as_path);
    // An input is connected by the call, in the file of the caller.
    if let Some((namespace, port)) = at.split_once(".in.")
        && let Some((caller, name)) = namespace.rsplit_once('/')
    {
        return (file(caller), Some(format!("modules.{name}.in.{port}")));
    }
    if let Some((namespace, port)) = at.split_once(".out.") {
        return (file(namespace), Some(format!("out.{port}")));
    }
    (file(at), None)
}
