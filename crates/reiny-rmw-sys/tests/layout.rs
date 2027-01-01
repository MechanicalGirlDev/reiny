//! Independent ABI checks against the installed Jazzy C and C++ headers.
#![cfg(all(
    feature = "jazzy",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#![allow(clippy::expect_used, clippy::wildcard_imports)]

#[path = "fixtures/build.rs"]
mod build;

use reiny_rmw_sys::jazzy::*;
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
    ($rust:ty, $c:path; $($field:ident $(=> $c_field:ident)?),+ $(,)?) => {
        Layout {
            rust_name: stringify!($rust),
            c_name: stringify!($c),
            size: size_of::<$rust>(),
            align: align_of::<$rust>(),
            offsets: &[$((c_field!($field $(=> $c_field)?), offset_of!($rust, $field))),+],
        }
    };
}

include!("fixtures/layouts.rs");

#[test]
fn every_complete_binding_has_a_layout_case() {
    let source = include_str!("../src/jazzy.rs");
    let structs: Vec<_> = source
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
    assert_eq!(mode & 0o7777, 0o700);
}

fn check_layouts(layouts: &[Layout], cpp: bool) {
    let (compiler, source, language, align) = if cpp {
        ("c++", "probe.cpp", "-std=c++17", "alignof")
    } else {
        ("cc", "probe.c", "-std=c11", "_Alignof")
    };
    let scratch = build::Scratch::new(source);
    let mut program =
        String::from("#include \"jazzy.hpp\"\n#include <stddef.h>\n#include <stdio.h>\n");
    if !cpp {
        program.push_str(include_str!("fixtures/signatures.h"));
    }
    program.push_str("\nint main(void) {\n");
    let mut expected = Vec::new();
    if !cpp {
        program.push_str("printf(\"%zu\\n\", (size_t)RMW_DEFAULT_DOMAIN_ID);\n");
        expected.push(("RMW_DEFAULT_DOMAIN_ID".into(), RMW_DEFAULT_DOMAIN_ID));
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
#[ignore = "requires the installed Jazzy C headers and compiler"]
fn jazzy_c_layout_and_signatures() {
    check_layouts(C, false);
    assert_eq!(RMW_DEFAULT_DOMAIN_ID, usize::MAX);
    assert_eq!(size_of::<rmw_init_options_t>(), 168);
    assert_eq!(offset_of!(rmw_init_options_t, enclave), 112);
    assert_eq!(size_of::<rmw_context_t>(), 200);
    assert_eq!(size_of::<rmw_gid_t>(), 24);
    assert_eq!(size_of::<rmw_message_info_t>(), 64);
    assert_eq!(
        size_of::<rosidl_typesupport_introspection_c__MessageMember>(),
        112
    );
    assert_eq!(
        size_of::<rosidl_typesupport_introspection_c__MessageMembers>(),
        64
    );
}

#[test]
#[ignore = "requires the installed Jazzy C++ headers and compiler"]
fn jazzy_cpp_layout() {
    check_layouts(CPP, true);
    assert_eq!(
        size_of::<rosidl_typesupport_introspection_cpp_MessageMember>(),
        112
    );
    assert_eq!(
        size_of::<rosidl_typesupport_introspection_cpp_MessageMembers>(),
        64
    );
}
