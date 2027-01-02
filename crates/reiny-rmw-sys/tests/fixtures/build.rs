use std::{
    fs,
    os::unix::fs::DirBuilderExt as _,
    path::PathBuf,
    process::{Command, Output},
};

pub(crate) struct Scratch(pub(crate) PathBuf);

impl Scratch {
    pub(crate) fn new(case: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("reiny-rmw-sys-{}-{case}", std::process::id()));
        // Created without access for others; the umask can only take more away.
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .expect("create test's private scratch directory");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        for name in ["probe.c", "probe.cpp", "probe", "messages.so"] {
            let _ = fs::remove_file(self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

pub(crate) fn compiler(name: &str) -> Command {
    let mut command = Command::new(name);
    command.args(["-Wall", "-Wextra", "-Werror"]);
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    command.arg("-I").arg(root.join("tools"));
    for package in fs::read_dir("/opt/ros/jazzy/include").expect("run in ros:jazzy-ros-base") {
        command
            .arg("-isystem")
            .arg(package.expect("read include entry").path());
    }
    command
}

pub(crate) fn run(command: &mut Command) -> Output {
    let output = command.output().expect("start test command");
    assert!(
        output.status.success(),
        "{command:?}: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    output
}
