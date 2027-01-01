//! Encoding decisions and wire round trips.
#![allow(clippy::unwrap_used)]
use reiny_ros_map::{
    FieldKind as K, FieldShape, MessageShape, cdr_to_proto, file_descriptor_set, proto_to_cdr,
};

macro_rules! one_field {
    ($name:literal, $kind:expr) => {
        MessageShape {
            name: $name,
            fields: &[FieldShape {
                name: "data",
                kind: $kind,
            }],
        }
    };
}

#[test]
fn bulk_floats_and_mixed_packing() {
    let shape = one_field!("samples/msg/Floats", K::Sequence(&K::Float32, None));
    let big = [0, 0, 0, 0, 0, 0, 0, 2, 63, 128, 0, 0, 128, 0, 0, 0];
    let little = [0, 1, 0, 0, 2, 0, 0, 0, 0, 0, 128, 63, 0, 0, 0, 128];
    let packed = [10, 8, 0, 0, 128, 63, 0, 0, 0, 128];
    let mixed = [13, 0, 0, 128, 63, 10, 0, 10, 4, 0, 0, 0, 128];
    assert_eq!(cdr_to_proto(&shape, &big).unwrap(), packed);
    assert_eq!(cdr_to_proto(&shape, &little).unwrap(), packed);
    assert_eq!(proto_to_cdr(&shape, &mixed).unwrap(), little);
}

#[test]
fn empty_packed_float_array_does_not_align_to_eight() {
    let shape = MessageShape {
        name: "samples/msg/EmptyFirst",
        fields: &[
            FieldShape {
                name: "values",
                kind: K::Sequence(&K::Float64, None),
            },
            FieldShape {
                name: "marker",
                kind: K::UInt8,
            },
        ],
    };
    let cdr = [0, 1, 0, 0, 0, 0, 0, 0, 42];
    assert_eq!(cdr_to_proto(&shape, &cdr).unwrap(), [10, 0, 16, 42]);
    assert_eq!(proto_to_cdr(&shape, &[10, 0, 16, 42]).unwrap(), cdr);
}

#[test]
fn protobuf_merge_and_unknown_fields() {
    let child = MessageShape {
        name: "samples/msg/Pair",
        fields: &[
            FieldShape {
                name: "x",
                kind: K::Int8,
            },
            FieldShape {
                name: "y",
                kind: K::UInt8,
            },
        ],
    };
    let shape = MessageShape {
        name: "samples/msg/Merges",
        fields: &[
            FieldShape {
                name: "child",
                kind: K::Message(&child),
            },
            FieldShape {
                name: "list",
                kind: K::Sequence(&K::Int8, None),
            },
            FieldShape {
                name: "blob",
                kind: K::Sequence(&K::UInt8, None),
            },
            FieldShape {
                name: "defaulted",
                kind: K::String(None),
            },
        ],
    };
    let proto = [
        10, 4, 8, 1, 16, 99, // child: x = -1, y = 99
        10, 2, 8, 4, // child: overwrite x, keep y
        16, 1, 18, 2, 2, 3, // repeated: unpacked then packed
        26, 1, 9, 26, 2, 4, 5, // bytes: last wins
        40, 99, 50, 2, 0, 0, 59, 64, 1, 60, // unknown varint, bytes and group
        73, 0, 0, 0, 0, 0, 0, 0, 0, 85, 0, 0, 0, 0, // unknown fixed values
    ];
    let cdr = [
        0, 1, 0, 0, 2, 99, 0, 0, 3, 0, 0, 0, 255, 1, 254, 0, 2, 0, 0, 0, 4, 5, 0, 0, 1, 0, 0, 0, 0,
    ];
    assert_eq!(proto_to_cdr(&shape, &proto).unwrap(), cdr);
}

#[test]
fn omitted_submessage_materializes_scalar_defaults() {
    let child = one_field!("samples/msg/Counter", K::UInt64);
    let parent = one_field!("samples/msg/Parent", K::Message(&child));
    assert_eq!(
        proto_to_cdr(&parent, &[]).unwrap(),
        [0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    );
}

#[test]
fn ros_width_and_bounds_are_not_in_descriptor() {
    let narrow = one_field!("samples/msg/Counter", K::Sequence(&K::UInt16, Some(10)));
    let wide = one_field!("samples/msg/Counter", K::Sequence(&K::UInt32, None));
    assert_eq!(
        file_descriptor_set(&narrow).unwrap(),
        file_descriptor_set(&wide).unwrap()
    );
}

#[test]
fn shape_dependent_default_expansion() {
    let names: Vec<_> = (0..1_000).map(|i| format!("f{i}")).collect();
    let fields: Vec<_> = names
        .iter()
        .map(|name| FieldShape {
            name,
            kind: K::UInt64,
        })
        .collect();
    let child = MessageShape {
        name: "samples/msg/Wide",
        fields: &fields,
    };
    let kind = K::Message(&child);
    let shape = one_field!("samples/msg/Batch", K::Sequence(&kind, None));
    let proto = [10, 0].repeat(100);
    assert_eq!(proto.len(), 200);
    assert_eq!(proto_to_cdr(&shape, &proto).unwrap().len(), 800_012);
}
