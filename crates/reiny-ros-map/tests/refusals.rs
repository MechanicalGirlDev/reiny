//! Shape and foreign-input refusal cases.
#![allow(clippy::unwrap_used)]
use reiny_ros_map::{
    FieldKind as K, FieldShape, MessageShape, cdr_to_proto, file_descriptor_set, proto_name,
    proto_source, proto_to_cdr, ros_name,
};

macro_rules! test_shape {
    ($kind:expr) => {
        MessageShape {
            name: "samples/msg/Input",
            fields: &[FieldShape {
                name: "data",
                kind: $kind,
            }],
        }
    };
}

#[test]
fn invalid_names() {
    assert!(proto_name("pkg/other/Thing").is_err());
    assert!(ros_name("pkg.msg.Thing.More").is_err());
}

#[test]
fn unsupported_long_double() {
    let shape = test_shape!(K::LongDouble);
    let assert_error = |error: reiny_ros_map::Error| {
        let message = error.to_string();
        assert!(
            message.contains("long double")
                && message.contains("data")
                && message.contains(shape.name),
            "{message}"
        );
    };
    assert_error(cdr_to_proto(&shape, &[0, 1, 0, 0]).unwrap_err());
    assert_error(proto_to_cdr(&shape, &[]).unwrap_err());
    assert_error(file_descriptor_set(&shape).unwrap_err());
    assert_error(proto_source(&shape).unwrap_err());
}

#[test]
fn unsupported_nested_shape_even_if_absent() {
    let child = test_shape!(K::LongDouble);
    let sub = K::Message(&child);
    let outer = MessageShape {
        name: "samples/msg/Outer",
        fields: &[FieldShape {
            name: "children",
            kind: K::Sequence(&sub, None),
        }],
    };
    assert!(
        proto_source(&outer)
            .unwrap_err()
            .to_string()
            .contains("children")
    );
    assert!(proto_to_cdr(&outer, &[]).is_err());
    assert!(cdr_to_proto(&outer, &[0, 1, 0, 0, 0, 0, 0, 0]).is_err());
}

#[test]
fn nonsensical_arrays() {
    let zero = test_shape!(K::Array(&K::Float32, 0));
    let inner = K::Array(&K::Bool, 1);
    let nested = test_shape!(K::Array(&inner, 1));
    assert!(proto_source(&zero).is_err());
    assert!(proto_source(&nested).is_err());
}

#[test]
fn duplicate_fields() {
    let field = FieldShape {
        name: "data",
        kind: K::Int8,
    };
    let shape = MessageShape {
        name: "samples/msg/Duplicate",
        fields: &[field, field],
    };
    assert!(proto_source(&shape).is_err());
}

#[test]
fn reserved_field_number() {
    let names: Vec<_> = (0..19_000).map(|i| format!("f{i}")).collect();
    let fields: Vec<_> = names
        .iter()
        .map(|name| FieldShape {
            name,
            kind: K::UInt8,
        })
        .collect();
    let shape = MessageShape {
        name: "samples/msg/Reserved",
        fields: &fields,
    };
    assert!(
        proto_source(&shape)
            .unwrap_err()
            .to_string()
            .contains("reserved protobuf field number")
    );
}

#[test]
fn invalid_utf8() {
    let shape = test_shape!(K::String(None));
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 2, 0, 0, 0, 255, 0]).is_err());
    assert!(proto_to_cdr(&shape, &[10, 1, 255]).is_err());
}

#[test]
fn malformed_cdr_string() {
    let shape = test_shape!(K::String(None));
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 1, 0, 0, 0, b'x']).is_err());
}

#[test]
fn string_bound() {
    let shape = test_shape!(K::String(Some(1)));
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 3, 0, 0, 0, b'a', b'b', 0]).is_err());
    assert!(proto_to_cdr(&shape, &[10, 2, b'a', b'b']).is_err());
}

#[test]
fn integer_range() {
    for kind in [K::UInt8, K::Int8] {
        let shape = test_shape!(kind);
        assert!(proto_to_cdr(&shape, &[8, 128, 2]).is_err());
    }
}

#[test]
fn boolean_range() {
    let shape = test_shape!(K::Bool);
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 2]).is_err());
    assert!(proto_to_cdr(&shape, &[8, 2]).is_err());
}

#[test]
fn fixed_count() {
    let numeric = test_shape!(K::Array(&K::Int16, 2));
    let bytes = test_shape!(K::Array(&K::UInt8, 2));
    for shape in [&numeric, &bytes] {
        assert!(proto_to_cdr(shape, &[]).is_err());
        assert!(proto_to_cdr(shape, &[10, 1, 0]).is_err());
        assert!(proto_to_cdr(shape, &[10, 3, 0, 0, 0]).is_err());
    }
}

#[test]
fn sequence_bound() {
    let shape = test_shape!(K::Sequence(&K::UInt8, Some(1)));
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 2, 0, 0, 0, 0, 0]).is_err());
    assert!(proto_to_cdr(&shape, &[10, 2, 0, 0]).is_err());
}

#[test]
fn cdr_header_and_tail() {
    let shape = test_shape!(K::UInt8);
    for input in [
        [0, 3, 0, 0, 7],
        [0, 1, 1, 0, 7],
        [0, 1, 0, 4, 7],
        [0, 1, 0, 3, 7],
    ] {
        assert!(cdr_to_proto(&shape, &input).is_err());
    }
    assert!(cdr_to_proto(&shape, &[0, 1, 0, 0, 7, 1]).is_err());
    assert_eq!(
        cdr_to_proto(&shape, &[0, 1, 0, 0, 7, 1, 2, 3]).unwrap(),
        [8, 7]
    );
    assert_eq!(
        cdr_to_proto(&shape, &[0, 1, 0, 3, 7, 1, 2, 3]).unwrap(),
        [8, 7]
    );
}

#[test]
fn malformed_proto() {
    let shape = test_shape!(K::UInt8);
    assert!(proto_to_cdr(&shape, &[0, 0]).is_err());
    assert!(proto_to_cdr(&shape, &[10, 1, 1]).is_err());
    assert!(proto_to_cdr(&shape, &[8, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2]).is_err());
    assert!(proto_to_cdr(&shape, &[19, 28]).is_err()); // Wrong end-group number.
}

#[test]
fn partial_packed_float() {
    let shape = test_shape!(K::Sequence(&K::Float32, None));
    assert!(proto_to_cdr(&shape, &[10, 3, 0, 0, 0]).is_err());
}

#[test]
fn unknown_group_depth() {
    let shape = test_shape!(K::UInt8);
    let groups = |n| [[19].repeat(n), [20].repeat(n)].concat();
    assert!(proto_to_cdr(&shape, &groups(32)).is_ok());
    assert!(proto_to_cdr(&shape, &groups(33)).is_err());
}

#[test]
fn conflicting_type_definitions() {
    let child_a = test_shape!(K::Int8);
    let child_b = test_shape!(K::Int16);
    let root = MessageShape {
        name: "samples/msg/Root",
        fields: &[
            FieldShape {
                name: "a",
                kind: K::Message(&child_a),
            },
            FieldShape {
                name: "b",
                kind: K::Message(&child_b),
            },
        ],
    };
    assert!(
        file_descriptor_set(&root)
            .unwrap_err()
            .to_string()
            .contains("conflicting definitions")
    );
}

#[test]
fn shape_depth_including_reused_subtree() {
    fn walk(level: usize, tip: &MessageShape<'_>, root: &MessageShape<'_>, count: usize) {
        if level == count {
            let shape = MessageShape {
                name: "samples/msg/Top",
                fields: &[
                    FieldShape {
                        name: "first",
                        kind: K::Message(root),
                    },
                    FieldShape {
                        name: "second",
                        kind: K::Message(tip),
                    },
                ],
            };
            assert_eq!(proto_source(&shape).is_ok(), count < 32);
            return;
        }
        let name = format!("samples/msg/Level{level}");
        let shape = MessageShape {
            name: &name,
            fields: &[FieldShape {
                name: "child",
                kind: K::Message(tip),
            }],
        };
        walk(level + 1, &shape, root, count);
    }
    let leaf = test_shape!(K::Int8);
    walk(1, &leaf, &leaf, 31);
    walk(1, &leaf, &leaf, 32);
}

#[test]
fn recursive_type_name() {
    let child = test_shape!(K::Bool);
    let root = test_shape!(K::Message(&child));
    assert!(
        file_descriptor_set(&root)
            .unwrap_err()
            .to_string()
            .contains("recursive message shape")
    );
}

#[test]
fn truncated_and_random_input() {
    let shape = MessageShape {
        name: "samples/msg/Fuzz",
        fields: &[
            FieldShape {
                name: "numbers",
                kind: K::Sequence(&K::Float64, None),
            },
            FieldShape {
                name: "text",
                kind: K::Sequence(&K::String(None), None),
            },
        ],
    };
    let proto = [10, 8, 1, 2, 3, 4, 5, 6, 7, 8, 18, 2, b'x', b'y'];
    let cdr = proto_to_cdr(&shape, &proto).unwrap();
    for len in 0..cdr.len() {
        assert!(cdr_to_proto(&shape, &cdr[..len]).is_err());
    }
    for len in [1, 2, 3, 9, 11, 12, 13] {
        assert!(proto_to_cdr(&shape, &proto[..len]).is_err());
    }
    let mut state = 0x5e3d_6a02_u32;
    for len in (0..128).cycle().take(8_192) {
        let bytes: Vec<_> = (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        let _ = proto_to_cdr(&shape, &bytes);
        for endian in [0, 1] {
            let input = [&[0, endian, 0, 0], bytes.as_slice()].concat();
            let _ = cdr_to_proto(&shape, &input);
        }
    }
}

const TEXT: MessageShape<'static> = test_shape!(K::String(None));

#[test]
fn a_string_with_a_nul_inside_is_refused_in_both_directions() {
    let error = proto_to_cdr(&TEXT, b"\x0a\x03a\0b")
        .unwrap_err()
        .to_string();
    assert!(error.contains("NUL") && error.contains("data"), "{error}");
    let error = cdr_to_proto(&TEXT, b"\0\x01\0\0\x04\0\0\0a\0b\0")
        .unwrap_err()
        .to_string();
    assert!(error.contains("NUL") && error.contains("data"), "{error}");
}

#[test]
fn a_replaced_string_still_has_to_be_utf_8() {
    let error = proto_to_cdr(&TEXT, b"\x0a\x01\xff\x0a\x01x")
        .unwrap_err()
        .to_string();
    assert!(error.contains("UTF-8"), "{error}");
    assert!(proto_to_cdr(&TEXT, b"\x0a\x01y\x0a\x01x").is_ok());
}
