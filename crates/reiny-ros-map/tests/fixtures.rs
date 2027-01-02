//! Cross-check descriptors and payloads against protoc and real rclpy samples.
#![allow(clippy::panic, clippy::unwrap_used)]
use prost::Message as _;
use prost_reflect::{DescriptorPool, DynamicMessage, Value};
use reiny_ros_map::{
    FieldKind as K, FieldShape, MessageShape, cdr_to_proto, file_descriptor_set, proto_name,
    proto_source, proto_to_cdr,
};
use serde_json::{Value as Json, json};
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    process::{Command, Stdio},
};

type Fields = Vec<(String, String)>;
type Shapes = BTreeMap<String, &'static MessageShape<'static>>;

// The shape references are shared across this short-lived test process.
fn retain<T>(item: T) -> &'static T {
    Box::leak(Box::new(item))
}

fn shape(
    name: &str,
    specs: &BTreeMap<String, Fields>,
    shapes: &mut Shapes,
) -> &'static MessageShape<'static> {
    if let Some(&shape) = shapes.get(name) {
        return shape;
    }
    let fields: Vec<_> = specs[name]
        .iter()
        .map(|(name, field)| FieldShape {
            name: retain(name.clone()),
            kind: kind(field, specs, shapes),
        })
        .collect();
    let shape = retain(MessageShape {
        name: retain(name.to_owned()),
        fields: Box::leak(fields.into_boxed_slice()),
    });
    shapes.insert(name.to_owned(), shape);
    shape
}

fn kind(text: &str, specs: &BTreeMap<String, Fields>, shapes: &mut Shapes) -> K<'static> {
    if let Some((item, bound)) = text.strip_suffix(']').and_then(|s| s.split_once('[')) {
        let item = retain(kind(item, specs, shapes));
        return match bound {
            "" => K::Sequence(item, None),
            _ if bound.starts_with("<=") => K::Sequence(item, Some(bound[2..].parse().unwrap())),
            _ => K::Array(item, bound.parse().unwrap()),
        };
    }
    match text {
        "bool" => K::Bool,
        "byte" | "char" | "uint8" => K::UInt8,
        "uint16" => K::UInt16,
        "uint32" => K::UInt32,
        "uint64" => K::UInt64,
        "int8" => K::Int8,
        "int16" => K::Int16,
        "int32" => K::Int32,
        "int64" => K::Int64,
        "float32" => K::Float32,
        "float64" => K::Float64,
        "string" => K::String(None),
        _ if text.starts_with("string<=") => K::String(Some(text[8..].parse().unwrap())),
        _ if text.contains('/') => K::Message(shape(text, specs, shapes)),
        _ => panic!("unrecognized type {text}"),
    }
}

fn to_json(value: &Value) -> Json {
    match value {
        Value::Bool(v) => json!(v),
        Value::I32(v) => json!(v),
        Value::I64(v) => json!(v),
        Value::U32(v) => json!(v),
        Value::U64(v) => json!(v),
        Value::F32(v) => json!(f64::from(*v)),
        Value::F64(v) => json!(v),
        Value::String(v) => json!(v),
        Value::Bytes(v) => json!(v.as_ref()),
        Value::Message(msg) => {
            use prost_reflect::ReflectMessage as _;
            msg.descriptor()
                .fields()
                .map(|f| (f.name().to_owned(), to_json(&msg.get_field(&f))))
                .collect()
        }
        Value::List(v) => Json::Array(v.iter().map(to_json).collect()),
        _ => panic!("unexpected value {value:?}"),
    }
}

fn depth(shape: &MessageShape<'_>) -> usize {
    shape
        .fields
        .iter()
        .map(|field| {
            let kind = match field.kind {
                K::Array(k, _) | K::Sequence(k, _) => *k,
                other => other,
            };
            if let K::Message(child) = kind {
                1 + depth(child)
            } else {
                1
            }
        })
        .max()
        .unwrap_or(1)
}

fn bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

fn compile(label: &str, shapes: &Shapes) -> Vec<u8> {
    let out = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("ros-map-fixtures")
        .join(label);
    let mut protoc = Command::new(protoc_bin_vendored::protoc_bin_path().unwrap());
    protoc.current_dir(&out).args([
        "-I.",
        "--include_imports",
        "--descriptor_set_out=compiled.pb",
    ]);
    for (name, shape) in shapes {
        let file = format!("{name}.proto");
        let path = out.join(&file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, proto_source(shape).unwrap()).unwrap();
        protoc.arg(file);
    }
    assert!(protoc.status().unwrap().success());
    fs::read(out.join("compiled.pb")).unwrap()
}

fn exercise(label: &str, input: &str, use_protoc: bool) -> Vec<(String, Vec<u8>, Json)> {
    let (specs, samples) = input.trim().split_once("\n\n").unwrap();
    let specs: BTreeMap<String, Fields> = specs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut shapes = Shapes::new();
    for name in specs.keys() {
        shape(name, &specs, &mut shapes);
    }
    let compiled = use_protoc.then(|| compile(label, &shapes));
    let mut deepest = 0;
    let mut deepest_name = String::new();
    let mut announced = 0;
    let mut implicit = 0;
    let mut output = Vec::new();
    for line in samples.lines() {
        let (name, hex, expected): (String, String, Json) = serde_json::from_str(line).unwrap();
        let shape = shapes[&name];
        let d = depth(shape);
        if d > deepest {
            deepest = d;
            deepest_name.clone_from(&name);
        }
        let description = file_descriptor_set(shape).unwrap();
        let name_proto = proto_name(&name).unwrap();
        if let Some(compiled) = &compiled {
            let fingerprint = |set: &[u8]| {
                reiny_build::message_fingerprint(set, &name_proto)
                    .unwrap()
                    .unwrap()
            };
            assert_eq!(
                fingerprint(&description),
                fingerprint(compiled),
                "{label} {name}"
            );
        }
        let pool = DescriptorPool::decode(description.as_slice()).unwrap();
        let descriptor = pool.get_message_by_name(&name_proto).unwrap();
        let cdr = bytes(&hex);
        announced += usize::from(cdr[3] != 0);
        let proto = cdr_to_proto(shape, &cdr)
            .unwrap_or_else(|e| panic!("{label} {name} ({:02x?}): {e}", &cdr[..4]));
        let message = DynamicMessage::decode(descriptor.clone(), proto.as_slice()).unwrap();
        assert_eq!(
            to_json(&Value::Message(message.clone())),
            expected,
            "{label} {name}"
        );
        let back = proto_to_cdr(shape, &message.encode_to_vec())
            .unwrap_or_else(|e| panic!("{label} {name}: {e}"));
        if cdr[3] == 0 && cdr.len() > back.len() {
            assert_eq!(cdr.len(), back.len().next_multiple_of(4), "{label} {name}");
            implicit += 1;
        }
        if use_protoc {
            assert_eq!(
                cdr.get(..back.len()),
                Some(back.as_slice()),
                "{label} {name}"
            );
        }
        let again = cdr_to_proto(shape, &back).unwrap();
        assert_eq!(
            DynamicMessage::decode(descriptor, again.as_slice()).unwrap(),
            message,
            "{label} {name}"
        );
        output.push((name, back, expected));
    }
    eprintln!(
        "{label}: {} types, depth {deepest} ({deepest_name}), {implicit} implicit and {announced} announced tails",
        output.len()
    );
    output
}

#[test]
fn checked_in_samples() {
    for (label, data) in [
        ("humble", include_str!("data/humble.jsonl")),
        ("jazzy", include_str!("data/jazzy.jsonl")),
        ("lyrical", include_str!("data/lyrical.jsonl")),
    ] {
        assert_eq!(exercise(label, data, true).len(), 32);
    }
}

#[test]
#[ignore = "requires a sourced ROS installation in a network-disabled container"]
fn installed_types() {
    use std::io::Write as _;
    let distro = std::env::var("ROS_DISTRO").unwrap();
    let generator = std::env::var_os("ROS_MAP_GENERATOR").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/generate.py"),
        PathBuf::from,
    );
    let result = Command::new("python3")
        .arg(&generator)
        .arg("--all")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let cases = exercise(&distro, &String::from_utf8(result.stdout).unwrap(), false);
    assert_ne!(cases, []);
    let mut verifier = Command::new("python3")
        .arg(generator)
        .arg("--check")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = verifier.stdin.take().unwrap();
    for case in cases {
        serde_json::to_writer(&mut stdin, &case).unwrap();
        stdin.write_all(b"\n").unwrap();
    }
    drop(stdin);
    assert!(verifier.wait().unwrap().success());
}
