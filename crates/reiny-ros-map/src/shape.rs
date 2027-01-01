use crate::Error;
use std::collections::{BTreeMap, BTreeSet};

/// A ROS message and its fields, in declaration order without constants.
#[derive(Clone, Copy, Debug)]
pub struct MessageShape<'a> {
    /// Fully qualified ROS type, such as `std_msgs/msg/String`.
    pub name: &'a str,
    /// Fields in `.msg` order; omit the synthetic storage member of an empty message.
    pub fields: &'a [FieldShape<'a>],
}

/// A named ROS field. Its position, not its name, sets its protobuf number.
#[derive(Clone, Copy, Debug)]
pub struct FieldShape<'a> {
    /// The field's `.msg` identifier.
    pub name: &'a str,
    /// The field's ROS kind, including any array or string bound.
    pub kind: FieldKind<'a>,
}

/// ROS field kinds, with integer widths in bits and bounds in elements or UTF-8 bytes.
#[derive(Clone, Copy, Debug)]
pub enum FieldKind<'a> {
    /// Boolean.
    Bool,
    /// Eight-bit unsigned integer (also ROS `byte` and `char`).
    UInt8,
    /// Sixteen-bit unsigned integer.
    UInt16,
    /// Thirty-two-bit unsigned integer.
    UInt32,
    /// Sixty-four-bit unsigned integer.
    UInt64,
    /// Eight-bit signed integer.
    Int8,
    /// Sixteen-bit signed integer.
    Int16,
    /// Thirty-two-bit signed integer.
    Int32,
    /// Sixty-four-bit signed integer.
    Int64,
    /// IEEE binary32.
    Float32,
    /// IEEE binary64.
    Float64,
    /// UTF-8 string with an optional maximum byte length.
    String(Option<u32>),
    /// Nested ROS message.
    Message(&'a MessageShape<'a>),
    /// Fixed array of scalar or message elements.
    Array(&'a FieldKind<'a>, u32),
    /// Sequence of scalar or message elements with an optional upper bound.
    Sequence(&'a FieldKind<'a>, Option<u32>),
    /// Unsupported `long double`; conversions and descriptor generation refuse it.
    LongDouble,
}

pub(crate) const DEPTH: usize = 32;
pub(crate) type Result<T> = std::result::Result<T, Error>;

impl FieldKind<'_> {
    pub(crate) fn parts(self) -> Result<(Self, Option<(bool, u32)>)> {
        let (kind, count) = match self {
            Self::Array(k, n) if n != 0 => (*k, Some((true, n))),
            Self::Sequence(k, n) => (*k, Some((false, n.unwrap_or(u32::MAX)))),
            _ => (self, None),
        };
        match kind {
            Self::Array(..) | Self::Sequence(..) => Err(Error::new("invalid array shape")),
            Self::LongDouble => Err(Error::new("unsupported long double")),
            _ => Ok((kind, count)),
        }
    }

    pub(crate) fn number(self) -> Option<(usize, u8, bool)> {
        Some(match self {
            Self::Bool | Self::UInt8 => (1, 0, false),
            Self::UInt16 => (2, 0, false),
            Self::UInt32 => (4, 0, false),
            Self::UInt64 => (8, 0, false),
            Self::Int8 => (1, 0, true),
            Self::Int16 => (2, 0, true),
            Self::Int32 => (4, 0, true),
            Self::Int64 => (8, 0, true),
            Self::Float32 => (4, 5, false),
            Self::Float64 => (8, 1, false),
            _ => return None,
        })
    }
}

pub(crate) fn ident(s: &str) -> bool {
    s.bytes()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub(crate) fn name_parts(s: &str, sep: char) -> Result<(&str, &str, &str)> {
    let (pkg, rest) = s.split_once(sep).ok_or(Error::new("invalid type name"))?;
    let (ns, name) = rest
        .split_once(sep)
        .ok_or(Error::new("invalid type name"))?;
    if ident(pkg) && matches!(ns, "msg" | "srv" | "action") && ident(name) {
        Ok((pkg, ns, name))
    } else {
        Err(Error::new("invalid type name"))
    }
}

// Postorder also puts every import before its dependants in the descriptor set.
pub(crate) fn ordered_shapes<'a>(root: &MessageShape<'a>) -> Result<Vec<MessageShape<'a>>> {
    let mut graph = ShapeGraph::default();
    graph.visit(*root, 0).map_err(|error| error.at(root.name))?;
    Ok(graph.ordered)
}

type ShapeKey<'a> = (&'a str, *const FieldShape<'a>, usize);

#[derive(Default)]
struct ShapeGraph<'a> {
    active: Vec<&'a str>,
    heights: BTreeMap<ShapeKey<'a>, usize>,
    definitions: BTreeMap<&'a str, &'a [FieldShape<'a>]>,
    ordered: Vec<MessageShape<'a>>,
}

impl<'a> ShapeGraph<'a> {
    fn visit(&mut self, shape: MessageShape<'a>, level: usize) -> Result<usize> {
        if level == DEPTH {
            return Err(Error::new("nesting limit"));
        }
        if self.active.contains(&shape.name) {
            return Err(Error::new("recursive message shape"));
        }
        let key = (shape.name, shape.fields.as_ptr(), shape.fields.len());
        if let Some(&height) = self.heights.get(&key) {
            if level + height > DEPTH {
                return Err(Error::new("nesting limit"));
            }
            return Ok(height);
        }
        if let Some(&fields) = self.definitions.get(shape.name)
            && !same_fields(fields, shape.fields)?
        {
            return Err(Error::new("conflicting definitions for ROS type"));
        }
        name_parts(shape.name, '/')?;
        self.active.push(shape.name);
        let mut names = BTreeSet::new();
        let mut height = 1;
        for (index, field) in shape.fields.iter().enumerate() {
            if !ident(field.name) || !names.insert(json_name(field.name)) {
                return Err(Error::new("invalid or duplicate protobuf field").at(field.name));
            }
            if index >= 18_999 {
                // The sequential numbering rule cannot skip the reserved range.
                return Err(Error::new("reserved protobuf field number").at(field.name));
            }
            let (kind, _) = field.kind.parts().map_err(|error| error.at(field.name))?;
            if let FieldKind::Message(child) = kind {
                let child_height = self
                    .visit(*child, level + 1)
                    .map_err(|error| error.at(child.name).at(field.name))?;
                height = height.max(child_height + 1);
            }
        }
        self.active.pop();
        self.heights.insert(key, height);
        if self.definitions.insert(shape.name, shape.fields).is_none() {
            self.ordered.push(shape);
        }
        Ok(height)
    }
}

// Compare local definitions; visit() checks each referenced definition separately.
fn same_fields(left: &[FieldShape<'_>], right: &[FieldShape<'_>]) -> Result<bool> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (a, b) in left.iter().zip(right) {
        let (left_kind, left_count) = a.kind.parts().map_err(|error| error.at(a.name))?;
        let (right_kind, right_count) = b.kind.parts().map_err(|error| error.at(b.name))?;
        let same_kind = match (left_kind, right_kind) {
            (FieldKind::Message(a), FieldKind::Message(b)) => a.name == b.name,
            (FieldKind::String(a), FieldKind::String(b)) => a == b,
            _ => std::mem::discriminant(&left_kind) == std::mem::discriminant(&right_kind),
        };
        if a.name != b.name || left_count != right_count || !same_kind {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn json_name(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    let mut capitalize = false;
    for ch in name.chars() {
        if ch == '_' {
            capitalize = true;
        } else {
            result.push(if capitalize {
                ch.to_ascii_uppercase()
            } else {
                ch
            });
            capitalize = false;
        }
    }
    result
}
