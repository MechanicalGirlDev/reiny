//! Wire contracts independent of ROS.
#![allow(clippy::unwrap_used)]
use reiny_ros_map::{
    FieldKind as K, FieldShape, MessageShape, cdr_buffer_to_proto, cdr_to_proto, proto_to_cdr,
};

fn shape(kind: K<'_>) -> MessageShape<'_> {
    MessageShape {
        name: "example_msgs/msg/Test",
        fields: Box::leak(Box::new([FieldShape { name: "data", kind }])),
    }
}

#[test]
fn both_endiannesses() {
    let shape = MessageShape {
        name: "example_msgs/msg/Pair",
        fields: &[
            FieldShape {
                name: "flag",
                kind: K::Bool,
            },
            FieldShape {
                name: "number",
                kind: K::Int32,
            },
        ],
    };
    let le = [0, 1, 0, 0, 1, 0, 0, 0, 0xfd, 0xff, 0xff, 0xff];
    let be = [0, 0, 0, 0, 1, 9, 8, 7, 0xff, 0xff, 0xff, 0xfd];
    assert_eq!(cdr_to_proto(&shape, &le).unwrap(), [8, 1, 16, 5]);
    assert_eq!(cdr_to_proto(&shape, &be).unwrap(), [8, 1, 16, 5]);
    assert_eq!(proto_to_cdr(&shape, &[8, 1, 16, 5]).unwrap(), le);
}

// `rmw_serialize` reports 16 bytes too many for one empty `JointTrajectoryPoint`.
#[test]
fn a_buffer_may_go_on_behind_the_message() {
    let shape = shape(K::UInt32);
    let message = [0, 1, 0, 0, 7, 0, 0, 0];
    for extra in [0, 1, 3, 4, 16, 156] {
        let mut buffer = message.to_vec();
        buffer.resize(message.len() + extra, 0xaa);
        assert_eq!(cdr_buffer_to_proto(&shape, &buffer).unwrap(), [8, 7]);
        assert_eq!(cdr_to_proto(&shape, &buffer).is_ok(), extra == 0, "{extra}");
    }
    assert!(cdr_buffer_to_proto(&shape, &message[..7]).is_err());
}

#[test]
fn zero_length_cdr_string() {
    let shape = shape(K::String(None));
    assert_eq!(
        cdr_to_proto(&shape, &[0, 1, 0, 0, 0, 0, 0, 0]).unwrap(),
        [10, 0]
    );
    assert_eq!(
        proto_to_cdr(&shape, &[]).unwrap(),
        [0, 1, 0, 0, 1, 0, 0, 0, 0]
    );
}

#[test]
fn huge_cdr_length() {
    let shape = shape(K::Sequence(&K::Float32, None));
    let error = cdr_to_proto(&shape, &[0, 1, 0, 0, 255, 255, 255, 255])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("data") && error.contains("truncated"),
        "{error}"
    );
}

#[test]
fn huge_proto_length() {
    let shape = shape(K::Sequence(&K::UInt8, None));
    let error = proto_to_cdr(&shape, &[10, 255, 255, 255, 255, 15])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("data") && error.contains("truncated"),
        "{error}"
    );
}

#[test]
fn no_occurrence_cap() {
    let point = MessageShape {
        name: "geometry_msgs/msg/Point32",
        fields: &[
            FieldShape {
                name: "x",
                kind: K::Float32,
            },
            FieldShape {
                name: "y",
                kind: K::Float32,
            },
            FieldShape {
                name: "z",
                kind: K::Float32,
            },
        ],
    };
    let kind = K::Message(&point);
    let seq = K::Sequence(&kind, None);
    let outer = shape(seq);
    let count = 1_048_577_u32;
    let proto = [10, 0].repeat(count as usize);
    let cdr = proto_to_cdr(&outer, &proto).unwrap();
    assert_eq!(&cdr[4..8], &count.to_le_bytes());
    assert_eq!(cdr.len(), 8 + 12 * count as usize);
}

#[test]
fn no_byte_cap() {
    let shape = shape(K::Sequence(&K::UInt8, None));
    let count = (64_u32 << 20) + 1;
    let mut cdr = vec![0, 1, 0, 0];
    cdr.extend_from_slice(&count.to_le_bytes());
    cdr.resize(8 + count as usize, 17);
    let proto = cdr_to_proto(&shape, &cdr).unwrap();
    assert_eq!(proto_to_cdr(&shape, &proto).unwrap(), cdr);
}
