//! Keep the library in memory until the process ends, and compile the guard for C++ exceptions.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    // ROS unloads its middleware while the process exits, and our threads still run then.
    if std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|os| os == "linux") {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-z,nodelete");
        #[cfg(any(feature = "humble", feature = "jazzy", feature = "lyrical"))]
        {
            println!("cargo:rerun-if-changed=src/linux/shim.cpp");
            cc::Build::new()
                .cpp(true)
                .std("c++17")
                .file("src/linux/shim.cpp")
                .compile("rmw_reiny_shim");
        }
    }
}
