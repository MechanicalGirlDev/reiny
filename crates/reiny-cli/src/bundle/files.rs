use super::{BTreeSet, Context, Path, PathBuf, Result, ensure};

pub(super) fn copy_config_tree(source: &Path, destination: &Path) -> Result<()> {
    std::fs::create_dir_all(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_config_tree(&entry.path(), &target)?;
        } else {
            copy_file(&entry.path(), &target)?;
        }
    }
    Ok(())
}

pub(super) fn copy_tree(
    source: &Path,
    destination: &Path,
    output: &Path,
    omit: &[&str],
    left_out: &mut BTreeSet<PathBuf>,
) -> Result<()> {
    std::fs::create_dir_all(destination)?;
    let mut entries = std::fs::read_dir(source)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let name = entry.file_name();
        if name == ".git" || name == ".reiny" || omit.iter().any(|omit| name == *omit) {
            continue;
        }
        let path = entry.path();
        // A symlink called `target` cannot be bundled and is build output by custom.
        if is_cargo_output(&path)
            || is_build_cache(&path)
            || (name == "target" && entry.file_type()?.is_symlink())
        {
            left_out.insert(path);
            continue;
        }
        if path.canonicalize()? == output {
            continue;
        }
        ensure!(
            !entry.file_type()?.is_symlink(),
            "runtime source tree contains a symlink; materialize it before bundling: {}",
            path.display()
        );
        let target = destination.join(name);
        if path.is_dir() {
            if is_previous_bundle(&path) {
                err!("warning: copying an earlier bundle: {}", path.display());
            }
            copy_tree(&path, &target, output, &[], left_out)?;
        } else {
            copy_file(&path, &target)?;
        }
    }
    Ok(())
}

/// Recognize a bundle by its deployment root and per-call runtime inventory.
fn is_previous_bundle(directory: &Path) -> bool {
    directory.join("deployment.yaml").is_file()
        && std::fs::read_dir(directory.join("bin")).is_ok_and(|calls| {
            calls
                .flatten()
                .any(|call| call.path().join(super::nodes::BUNDLE_FILES).is_file())
        })
}

/// Whether Cargo made this directory, whatever it is called. A directory merely
/// named `target` holds runtime files like any other.
pub(super) fn is_cargo_output(directory: &Path) -> bool {
    directory.join(".rustc_info.json").is_file()
        || std::fs::read_to_string(directory.join("CACHEDIR.TAG"))
            .is_ok_and(|tag| tag.contains("created by cargo"))
}

/// reiny's own cache, `<base>/cargo/<digest>`: with `CARGO_TARGET_DIR` as the base,
/// Cargo tags only the digest directories.
fn is_build_cache(directory: &Path) -> bool {
    directory.file_name().is_some_and(|name| name == "cargo")
        && std::fs::read_dir(directory).is_ok_and(|entries| {
            entries.flatten().any(|entry| {
                let name = entry.file_name();
                name.len() == 32
                    && name
                        .to_str()
                        .is_some_and(|name| name.bytes().all(|byte| byte.is_ascii_hexdigit()))
                    && is_cargo_output(&entry.path())
            })
        })
}

pub(super) fn copy_file(src: &Path, dst: &Path) -> Result<()> {
    if dst.exists() {
        ensure!(
            std::fs::read(src)? == std::fs::read(dst)?,
            "bundle file collision: {} -> {}",
            src.display(),
            dst.display()
        );
        return Ok(());
    }
    std::fs::create_dir_all(dst.parent().context("copied file has no parent")?)?;
    std::fs::copy(src, dst)
        .with_context(|| format!("copying {} -> {}", src.display(), dst.display()))?;
    Ok(())
}

/// Unix loaders do not search an executable's directory by default. A tiny
/// exec wrapper supplies that directory even after immutable artifact staging.
/// The native executable uses a runtime-library suffix so staging retains it.
pub(super) fn copy_executable(src: &Path, dst: &Path) -> Result<()> {
    if !cfg!(unix) {
        return copy_file(src, dst);
    }
    let name = dst
        .file_name()
        .context("executable has no filename")?
        .to_str()
        .context("executable filename is not UTF-8")?;
    let native_name = format!("{name}.runtime.so");
    let native = dst.with_file_name(&native_name);
    copy_file(src, &native)?;
    ensure!(
        !dst.exists(),
        "executable wrapper collision: {}",
        dst.display()
    );
    std::fs::write(dst, wrapper(&native_name))?;
    std::fs::set_permissions(dst, std::fs::metadata(src)?.permissions())?;
    Ok(())
}

/// `$0` is followed through symlinks, since the library and native file are beside
/// the wrapper and not beside a link to it.
fn wrapper(native_name: &str) -> String {
    format!(
        r#"#!/bin/sh
SELF=$0
while [ -L "$SELF" ]; do
    LINK=$(readlink "$SELF") || exit 1
    case $LINK in
        /*) SELF=$LINK ;;
        *) SELF=$(dirname -- "$SELF")/$LINK ;;
    esac
done
HERE=$(CDPATH= cd -- "$(dirname -- "$SELF")" && pwd) || exit 1
LD_LIBRARY_PATH="$HERE${{LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}}" DYLD_LIBRARY_PATH="$HERE${{DYLD_LIBRARY_PATH:+:$DYLD_LIBRARY_PATH}}" exec "$HERE/{native_name}" "$@"
"#
    )
}

/// The native file behind an executable that an earlier bundle wrapped.
pub(super) fn wrapped_native(executable: &Path) -> Option<PathBuf> {
    let name = executable.file_name()?.to_str()?;
    let native = executable.with_file_name(format!("{name}.runtime.so"));
    let script = std::fs::read(executable).ok()?;
    let exec = format!("exec \"$HERE/{name}.runtime.so\" \"$@\"");
    (script.starts_with(b"#!/bin/sh\n")
        && script
            .windows(exec.len())
            .any(|part| part == exec.as_bytes())
        && native.is_file())
    .then_some(native)
}

pub(super) fn is_runtime_library(path: &Path) -> bool {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_default();
    name.ends_with(".dll")
        || name.ends_with(".dylib")
        || name.ends_with(".so")
        || name.contains(".so.")
}

/// Linux linker-resolved dependencies supplement the immutable staged libraries.
pub(super) fn collect_libs(
    bin: &Path,
    library_dir: Option<&Path>,
    include_system: bool,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    if !cfg!(target_os = "linux") {
        return Ok(());
    }
    let mut command = std::process::Command::new("ldd");
    if let Some(directory) = library_dir {
        command.env("LD_LIBRARY_PATH", directory);
    }
    let output = command
        .arg(bin)
        .output()
        .context("ldd is required to discover Linux runtime libraries")?;
    if !output.status.success() {
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        ensure!(
            text.contains("not a dynamic executable") || text.contains("statically linked"),
            "ldd failed for {}: {text}",
            bin.display()
        );
        return Ok(());
    }
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        if let Some((_, rest)) = line.split_once("=>") {
            let path = rest.split_whitespace().next().unwrap_or("");
            ensure!(
                path != "not",
                "unresolved runtime library for {}: {line}",
                bin.display()
            );
            if !path.is_empty() && (include_system || !is_system_lib(path)) {
                ensure!(
                    Path::new(path).is_file(),
                    "resolved runtime library missing: {path}"
                );
                out.push(PathBuf::from(path));
            }
        }
    }
    Ok(())
}

pub(super) fn is_system_lib(path: &str) -> bool {
    path.contains("ld-linux")
        || path.contains("linux-vdso")
        || path.starts_with("/lib/")
        || path.starts_with("/lib64/")
        || path.starts_with("/usr/lib/")
        || path.starts_with("/usr/lib64/")
}
