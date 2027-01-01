//! Measure only in-process conversion, including output allocation.
#![allow(clippy::unwrap_used)]
use reiny_ros_map::{FieldKind, FieldShape, MessageShape, cdr_to_proto, proto_to_cdr};
use std::{hint::black_box, time::Instant};

fn measure(mut convert: impl FnMut() -> Vec<u8>, expected: &[u8]) {
    for _ in 0..3 {
        assert_eq!(convert(), expected);
    }
    let mut samples = [0.0; 21];
    for elapsed in &mut samples {
        let start = Instant::now();
        let converted = black_box(convert());
        *elapsed = start.elapsed().as_secs_f64() * 1_000.0;
        assert_eq!(converted, expected);
    }
    samples.sort_by(f64::total_cmp);
    let mean = samples.iter().sum::<f64>() / 21.0;
    println!(
        "ms mean={mean:.3} p50={:.3} p95={:.3} p99={:.3}",
        samples[10], samples[19], samples[20]
    );
}

fn bench(kind: FieldKind<'_>, count: u32, sample: &[u8], label: &str) {
    let shape = MessageShape {
        name: "example_msgs/msg/Bench",
        fields: &[FieldShape {
            name: "data",
            kind: FieldKind::Sequence(&kind, None),
        }],
    };
    let mut cdr = vec![0, 1, 0, 0];
    cdr.extend_from_slice(&count.to_le_bytes());
    cdr.extend_from_slice(&sample.repeat(count as usize));
    let proto = cdr_to_proto(&shape, &cdr).unwrap();
    print!("{label} CDR -> protobuf: ");
    measure(|| cdr_to_proto(&shape, black_box(&cdr)).unwrap(), &proto);
    print!("{label} protobuf -> CDR: ");
    measure(|| proto_to_cdr(&shape, black_box(&proto)).unwrap(), &cdr);
}

fn main() {
    bench(FieldKind::UInt8, 6_000_000, &[0x5a], "uint8[6000000]");
    bench(
        FieldKind::Float32,
        1_000_000,
        &(-0.25_f32).to_le_bytes(),
        "float32[1000000]",
    );
}
