use crate::{
    Error, FieldKind as K, MessageShape, proto_name,
    shape::{Result, json_name, name_parts, ordered_shapes},
};
use prost::Message as _;
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    field_descriptor_proto::{Label, Type},
};
use std::{collections::BTreeSet, fmt::Write as _};

fn file(shape: &MessageShape<'_>) -> Result<FileDescriptorProto> {
    let (p, ns, name) = name_parts(shape.name, '/')?;
    let mut dependency = BTreeSet::new();
    let mut fields = Vec::new();
    for (i, f) in shape.fields.iter().enumerate() {
        let number =
            i32::try_from(i + 1).map_err(|_| Error::new("invalid protobuf field number"))?;
        let (kind, array) = f.kind.parts()?;
        let mut type_name = None;
        let t = match kind {
            K::UInt8 if array.is_some() => Type::Bytes,
            K::UInt8 | K::UInt16 | K::UInt32 => Type::Uint32,
            K::Int8 | K::Int16 | K::Int32 => Type::Sint32,
            K::UInt64 => Type::Uint64,
            K::Int64 => Type::Sint64,
            K::Bool => Type::Bool,
            K::Float32 => Type::Float,
            K::Float64 => Type::Double,
            K::String(_) => Type::String,
            K::Message(sub) => {
                type_name = Some(format!(".{}", proto_name(sub.name)?));
                dependency.insert(format!("{}.proto", sub.name));
                Type::Message
            }
            _ => return Err(Error::new("invalid field kind")),
        };
        let label = if array.is_some() && t != Type::Bytes {
            Label::Repeated
        } else {
            Label::Optional
        };
        fields.push(FieldDescriptorProto {
            name: Some(f.name.into()),
            number: Some(number),
            label: Some(label as i32),
            r#type: Some(t as i32),
            type_name,
            json_name: Some(json_name(f.name)),
            ..Default::default()
        });
    }
    Ok(FileDescriptorProto {
        name: Some(format!("{}.proto", shape.name)),
        package: Some(format!("{p}.{ns}")),
        dependency: dependency.into_iter().collect(),
        message_type: vec![DescriptorProto {
            name: Some(name.into()),
            field: fields,
            ..Default::default()
        }],
        syntax: Some("proto3".into()),
        ..Default::default()
    })
}

/// Return an encoded protobuf `FileDescriptorSet`, including all transitive imports.
pub fn file_descriptor_set(shape: &MessageShape<'_>) -> Result<Vec<u8>> {
    let files = ordered_shapes(shape)?
        .iter()
        .map(file)
        .collect::<Result<_>>()?;
    Ok(FileDescriptorSet { file: files }.encode_to_vec())
}

/// Generate the `.proto` for this message. Write each referenced shape's source
/// under its ROS name plus `.proto` on the compiler's import path.
///
/// # Errors
/// Returns an error when the shape cannot be represented.
pub fn proto_source(shape: &MessageShape<'_>) -> Result<String> {
    ordered_shapes(shape)?;
    let file = file(shape)?;
    let mut out = format!("syntax = \"proto3\";\npackage {};\n", file.package());
    for dep in &file.dependency {
        let _ = writeln!(out, "import \"{dep}\";");
    }
    let msg = &file.message_type[0];
    let _ = writeln!(out, "message {} {{", msg.name());
    for field in &msg.field {
        let label = if field.label() == Label::Repeated {
            "repeated "
        } else {
            ""
        };
        let kind = field
            .type_name
            .clone()
            .unwrap_or_else(|| format!("{:?}", field.r#type()).to_ascii_lowercase());
        let _ = writeln!(
            out,
            "  {label}{kind} {} = {};",
            field.name(),
            field.number()
        );
    }
    out.push_str("}\n");
    Ok(out)
}
