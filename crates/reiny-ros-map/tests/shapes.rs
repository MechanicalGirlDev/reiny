//! Shared shape graphs may repeat a type definition without sharing storage.
#![allow(clippy::unwrap_used)]
use reiny_ros_map::{FieldKind as K, FieldShape, MessageShape, file_descriptor_set, proto_source};

#[test]
fn equal_definitions_do_not_need_pointer_identity() {
    let first_fields = vec![FieldShape {
        name: "data",
        kind: K::Int8,
    }];
    let second_fields = first_fields.clone();
    let first = MessageShape {
        name: "samples/msg/Child",
        fields: &first_fields,
    };
    let second = MessageShape {
        name: first.name,
        fields: &second_fields,
    };
    let root_fields = [
        FieldShape {
            name: "a",
            kind: K::Message(&first),
        },
        FieldShape {
            name: "b",
            kind: K::Message(&second),
        },
    ];
    let shape = MessageShape {
        name: "samples/msg/Parent",
        fields: &root_fields,
    };
    let source = proto_source(&shape).unwrap();
    assert_eq!(source.matches("import").count(), 1);
    let set = <prost_types::FileDescriptorSet as prost::Message>::decode(
        file_descriptor_set(&shape).unwrap().as_slice(),
    )
    .unwrap();
    assert_eq!(set.file.len(), 2);
}
