//! Independent ABI checks against the installed C and C++ headers of the selected distribution.
#![cfg(all(
    any(feature = "humble", feature = "jazzy", feature = "lyrical"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#![allow(clippy::expect_used, clippy::wildcard_imports)]

#[path = "fixtures/build.rs"]
mod build;

use build::ros::*;
use std::{
    fmt::Write as _,
    fs,
    mem::{align_of, offset_of, size_of},
    process::Command,
};

struct Layout {
    rust_name: &'static str,
    c_name: &'static str,
    size: usize,
    align: usize,
    offsets: &'static [(&'static str, usize)],
}

macro_rules! c_field {
    ($rust:ident => $c:ident) => {
        stringify!($c)
    };
    ($rust:ident) => {
        stringify!($rust)
    };
}

macro_rules! layout {
    ($rust:ty, $c:path; $($(#[cfg($has:meta)])? $field:ident $(=> $c_field:ident)?),+ $(,)?) => {
        Layout {
            rust_name: stringify!($rust),
            c_name: stringify!($c),
            size: size_of::<$rust>(),
            align: align_of::<$rust>(),
            offsets: &[$($(#[cfg($has)])? (c_field!($field $(=> $c_field)?), offset_of!($rust, $field))),+],
        }
    };
}

include!("fixtures/layouts.rs");

/// The sizes that `docs/design/ros2-rmw.md` states for the distributions, in this order:
/// `rmw_init_options_t`, where its `enclave` is, `rmw_context_t`, `rmw_gid_t`,
/// `rmw_message_info_t`, `rmw_subscription_options_t`, `rmw_topic_endpoint_info_t`, and
/// `MessageMember` and `MessageMembers` of introspection.
#[cfg(feature = "humble")]
const SIZES: [usize; 9] = [104, 48, 136, 32, 72, 24, 144, 112, 56];
#[cfg(feature = "jazzy")]
const SIZES: [usize; 9] = [168, 112, 200, 24, 64, 24, 168, 112, 64];
#[cfg(feature = "lyrical")]
const SIZES: [usize; 9] = [160, 104, 192, 24, 64, 32, 168, 120, 64];

#[test]
fn every_complete_binding_has_a_layout_case() {
    let structs: Vec<_> = build::BINDINGS
        .split("\npub struct ")
        .skip(1)
        .filter_map(|item| {
            let (name, body) = item.split_once(" {\n")?;
            let (body, _) = body.split_once("\n}")?;
            (!body.contains("_unused: [u8; 0]")).then_some((name, body))
        })
        .collect();
    assert_eq!(structs.len(), C.len() + CPP.len());
    for (name, body) in structs {
        let case = C
            .iter()
            .chain(CPP)
            .find(|case| case.rust_name == name)
            .expect("missing layout case");
        let fields: Vec<_> = body
            .lines()
            .filter_map(|line| {
                line.strip_prefix("    pub ")?
                    .split_once(':')
                    .map(|(field, _)| field)
            })
            .collect();
        let tested: Vec<_> = case
            .offsets
            .iter()
            .map(|(field, _)| match *field {
                "impl" => "impl_",
                "str" => "str_",
                name => name,
            })
            .collect();
        assert_eq!(fields, tested, "{name}");
    }
}

#[test]
fn scratch_directory_is_private() {
    use std::os::unix::fs::PermissionsExt as _;

    let scratch = build::Scratch::new("permissions");
    let mode = fs::metadata(&scratch.0)
        .expect("read scratch directory metadata")
        .permissions()
        .mode();
    assert_eq!(mode & 0o077, 0);
}

fn check_layouts(layouts: &[Layout], cpp: bool) {
    let (compiler, source, language, align) = if cpp {
        ("c++", "probe.cpp", "-std=c++17", "alignof")
    } else {
        ("cc", "probe.c", "-std=c11", "_Alignof")
    };
    let scratch = build::Scratch::new(source);
    let mut program =
        String::from("#include \"ros.hpp\"\n#include <stddef.h>\n#include <stdio.h>\n");
    if !cpp {
        program.push_str(include_str!("fixtures/signatures.h"));
    }
    program.push_str("\nint main(void) {\n");
    let mut expected = Vec::new();
    if !cpp {
        program.push_str("printf(\"%zu\\n\", (size_t)RMW_DEFAULT_DOMAIN_ID);\n");
        expected.push(("RMW_DEFAULT_DOMAIN_ID".into(), RMW_DEFAULT_DOMAIN_ID));
        // The numbers of the events differ between all three distributions.
        program.push_str("printf(\"%zu\\n\", (size_t)RMW_EVENT_MESSAGE_LOST);\n");
        expected.push((
            "RMW_EVENT_MESSAGE_LOST".into(),
            RMW_EVENT_MESSAGE_LOST as usize,
        ));
    }
    for case in layouts {
        let name = case.rust_name;
        let c = case.c_name;
        writeln!(
            program,
            "printf(\"%zu\\n%zu\\n\", sizeof({c}), {align}({c}));"
        )
        .expect("write to String");
        expected.push((format!("sizeof {name}"), case.size));
        expected.push((format!("alignof {name}"), case.align));
        for (field, offset) in case.offsets {
            writeln!(program, "printf(\"%zu\\n\", offsetof({c}, {field}));")
                .expect("write to String");
            expected.push((format!("{name}.{field}"), *offset));
        }
    }
    program.push_str("return 0;\n}\n");
    fs::write(scratch.0.join(source), program).expect("write probe");
    let binary = scratch.0.join("probe");
    build::run(
        build::compiler(compiler)
            .arg(language)
            .arg(scratch.0.join(source))
            .arg("-o")
            .arg(&binary),
    );
    let output = build::run(&mut Command::new(binary));
    let output = String::from_utf8(output.stdout).expect("probe prints ASCII");
    let values: Vec<_> = output
        .lines()
        .map(|line| line.parse::<usize>().expect("numeric layout value"))
        .collect();
    assert_eq!(values.len(), expected.len());
    for (actual, (item, expected)) in values.into_iter().zip(expected) {
        assert_eq!(actual, expected, "{item} (C/C++ vs Rust)");
    }
}

#[test]
#[ignore = "requires the installed C headers of the distribution and a compiler"]
fn c_layout_and_signatures() {
    check_layouts(C, false);
    assert_eq!(RMW_DEFAULT_DOMAIN_ID, usize::MAX);
    assert_eq!(
        [
            size_of::<rmw_init_options_t>(),
            offset_of!(rmw_init_options_t, enclave),
            size_of::<rmw_context_t>(),
            size_of::<rmw_gid_t>(),
            size_of::<rmw_message_info_t>(),
            size_of::<rmw_subscription_options_t>(),
            size_of::<rmw_topic_endpoint_info_t>(),
            size_of::<rosidl_typesupport_introspection_c__MessageMember>(),
            size_of::<rosidl_typesupport_introspection_c__MessageMembers>(),
        ],
        SIZES
    );
}

#[test]
#[ignore = "requires the installed C++ headers of the distribution and a compiler"]
fn cpp_layout() {
    check_layouts(CPP, true);
    assert_eq!(
        [
            size_of::<rosidl_typesupport_introspection_cpp_MessageMember>(),
            size_of::<rosidl_typesupport_introspection_cpp_MessageMembers>(),
        ],
        SIZES[7..]
    );
}
