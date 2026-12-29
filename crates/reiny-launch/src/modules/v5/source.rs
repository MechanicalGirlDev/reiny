//! What a `source` names: a directory, or a module of a Git repository, and what a fetched
//! repository may name.

use std::path::{Path, PathBuf};

use serde_yaml::Value;

use super::Translation;
use crate::acquire::GitSource;
use crate::checkout::{fetched_url, local_source};
use crate::modules::{ModuleError, absolute};

impl Translation<'_> {
    /// The directory of the `source` of the call at `at`, and the root of the Git checkout
    /// it is in, if it is in one.
    pub(super) fn source(
        &mut self,
        at: &str,
        namespace: &str,
        written: &Value,
    ) -> Result<(PathBuf, Option<PathBuf>), ModuleError> {
        match written {
            Value::String(source) => self.local(at, namespace, Path::new(source)),
            Value::Mapping(_) => {
                let source: GitSource = serde_yaml::from_value(written.clone())
                    .map_err(|error| self.error(format!("{at}.source: {error}")))?;
                if self.scope.checkout.is_some() {
                    fetched_url(namespace, &source.git).map_err(|error| {
                        self.error(format!(
                            "{at}.source.git: {error:#}; write an https or ssh URL"
                        ))
                    })?;
                }
                let (checkout, module) =
                    self.resolver
                        .resolve_in_checkout(namespace, &self.scope.dir, &source)?;
                // The manifest there may be a link to outside the checkout.
                let module = local_source(namespace, &checkout, &module, Path::new("."))
                    .map_err(|error| self.error(format!("{at}.source: {error:#}")))?;
                Ok((module, Some(checkout)))
            }
            _ => Err(self.error(format!(
                "{at}.source: write a directory, or `{{git: ..., ref: ...}}`"
            ))),
        }
    }

    fn local(
        &self,
        at: &str,
        namespace: &str,
        written: &Path,
    ) -> Result<(PathBuf, Option<PathBuf>), ModuleError> {
        let Some(checkout) = &self.scope.checkout else {
            let source = absolute(&self.scope.dir, written);
            let directory = std::fs::canonicalize(&source).map_err(|error| {
                self.error(format!("{at}.source: {}: {error}", source.display()))
            })?;
            return Ok((directory, None));
        };
        let directory =
            local_source(namespace, checkout, &self.scope.dir, written).map_err(|error| {
                self.error(format!(
                    "{at}.source: {error:#}; write a directory of the same repository"
                ))
            })?;
        Ok((directory, Some(checkout.clone())))
    }
}
