//! Keep the library in memory until the process ends.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // ROS unloads its middleware while the process exits, and our threads still run then.
    if std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|os| os == "linux") {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-z,nodelete");
    }
}
