use crate::{
    Error, FieldKind as K, MessageShape,
    shape::{Result, ordered_shapes},
    wire::{Value, cut, field, item, length, load, put_var, skip},
};

/// Convert CDR1 with a four-byte encapsulation header to protobuf.
/// Accepts both byte orders; CDR alignment starts after the header.
pub fn cdr_to_proto(shape: &MessageShape<'_>, bytes: &[u8]) -> Result<Vec<u8>> {
    let (out, rest, implicit_padding) = convert(shape, bytes)?;
    if rest != 0 && rest != implicit_padding {
        return Err(Error::new("trailing CDR bytes").at(shape.name));
    }
    Ok(out)
}

/// As [`cdr_to_proto`], for a buffer that may go on behind the message. What follows the last
/// field is ignored. `rmw_serialize` of `rmw_fastrtps_cpp` gives such buffers: their length is an
/// upper estimate, and the bytes after the message are uninitialized.
pub fn cdr_buffer_to_proto(shape: &MessageShape<'_>, bytes: &[u8]) -> Result<Vec<u8>> {
    convert(shape, bytes).map(|(out, ..)| out)
}

/// The protobuf, how many bytes are left, and how many may be left as unannounced padding.
fn convert(shape: &MessageShape<'_>, bytes: &[u8]) -> Result<(Vec<u8>, usize, usize)> {
    let (mut input, announced_padding) = Cdr::new(bytes).map_err(|error| error.at(shape.name))?;
    ordered_shapes(shape)?;
    let mut out = Vec::new();
    encode(shape, &mut input, &mut out).map_err(|error| error.at(shape.name))?;
    let implicit_padding = if announced_padding == 0 {
        padding(input.position(), 4)
    } else {
        0
    };
    Ok((out, input.rest.len(), implicit_padding))
}

/// Convert protobuf to little-endian CDR1, with zero alignment padding.
/// Unknown fields are ignored; omitted singular fields take protobuf defaults.
pub fn proto_to_cdr(shape: &MessageShape<'_>, bytes: &[u8]) -> Result<Vec<u8>> {
    ordered_shapes(shape)?;
    let mut out = vec![0, 1, 0, 0];
    decode(shape, [bytes], &mut out, 0).map_err(|error| error.at(shape.name))?;
    Ok(out)
}

struct Cdr<'a> {
    rest: &'a [u8],
    size: usize,
    big: bool,
}

impl<'a> Cdr<'a> {
    fn new(bytes: &'a [u8]) -> Result<(Self, u8)> {
        let (header, payload) = bytes
            .split_at_checked(4)
            .ok_or(Error::new("short CDR header"))?;
        let [0, endian @ (0 | 1), 0, tail @ 0..=3] = *header else {
            return Err(Error::new("unsupported CDR encapsulation"));
        };
        let size = payload
            .len()
            .checked_sub(usize::from(tail))
            .ok_or(Error::new("short CDR padding"))?;
        Ok((
            Self {
                rest: &payload[..size],
                size,
                big: endian == 0,
            },
            tail,
        ))
    }

    fn position(&self) -> usize {
        self.size - self.rest.len()
    }

    fn take(&mut self, count: usize, alignment: usize) -> Result<&'a [u8]> {
        let skip = padding(self.position(), alignment);
        cut(&mut self.rest, skip)?;
        cut(&mut self.rest, count)
    }

    fn read_length(&mut self) -> Result<usize> {
        let big = self.big;
        length(load(self.take(4, 4)?, big))
    }
}

fn tag(out: &mut Vec<u8>, field: usize, wire: u8) -> Result<()> {
    put_var(out, (field as u64) << 3 | u64::from(wire))
}

fn delimited(out: &mut Vec<u8>, field: usize, body: &[u8]) -> Result<()> {
    tag(out, field, 2)?;
    put_var(out, body.len() as u64)?;
    out.extend_from_slice(body);
    Ok(())
}

fn mask(width: usize) -> u64 {
    u64::MAX >> (64 - width * 8)
}

fn check_count(count: usize, array: Option<(bool, u32)>) -> Result<()> {
    if let Some((fixed, limit)) = array {
        let n = usize::try_from(limit).map_err(|_| Error::new("length overflow"))?;
        if fixed && count != n {
            return Err(Error::new("wrong fixed array length"));
        }
        if count > n {
            return Err(Error::new("sequence bound exceeded"));
        }
    }
    Ok(())
}

fn text(raw: &[u8], bound: Option<u32>) -> Result<&[u8]> {
    std::str::from_utf8(raw).map_err(|_| Error::new("invalid UTF-8"))?;
    // A node in C or Python would read the string only up to there.
    if raw.contains(&0) {
        return Err(Error::new("string with a NUL character"));
    }
    if bound.is_some_and(|n| raw.len() as u64 > u64::from(n)) {
        return Err(Error::new("string bound exceeded"));
    }
    Ok(raw)
}

fn encode(shape: &MessageShape<'_>, cdr: &mut Cdr<'_>, out: &mut Vec<u8>) -> Result<()> {
    if shape.fields.is_empty() {
        cdr.take(1, 1)?;
    }
    for (index, field) in shape.fields.iter().enumerate() {
        encode_field(field.kind, index + 1, cdr, out).map_err(|error| error.at(field.name))?;
    }
    Ok(())
}

fn encode_field(field: K<'_>, number: usize, cdr: &mut Cdr<'_>, out: &mut Vec<u8>) -> Result<()> {
    let (kind, array) = field.parts()?;
    let count = match array {
        Some((true, count)) => length(count.into())?,
        Some((false, _)) => cdr.read_length()?,
        None => 1,
    };
    check_count(count, array)?;
    if array.is_some() && matches!(kind, K::UInt8) {
        delimited(out, number, cdr.take(count, 1)?)?;
    } else if let Some((width, wire, signed)) = kind.number() {
        if array.is_some() && wire != 0 {
            let size = count
                .checked_mul(width)
                .ok_or(Error::new("length overflow"))?;
            let bytes = if size == 0 {
                &[]
            } else {
                cdr.take(size, width)?
            };
            delimited(out, number, bytes)?;
            if cdr.big {
                let offset = out.len() - size;
                for chunk in out[offset..].chunks_exact_mut(width) {
                    chunk.reverse();
                }
            }
            return Ok(());
        }
        let mut pack = Vec::new();
        let target = if array.is_some() {
            &mut pack
        } else {
            tag(out, number, wire)?;
            &mut *out
        };
        for _ in 0..count {
            let value = load(cdr.take(width, width)?, cdr.big);
            if matches!(kind, K::Bool) && value > 1 {
                return Err(Error::new("invalid CDR boolean"));
            }
            if wire != 0 {
                target.extend_from_slice(&value.to_le_bytes()[..width]);
            } else {
                let sign = (value >> (width * 8 - 1)).wrapping_neg();
                put_var(
                    target,
                    if signed {
                        ((value << 1) ^ sign) & mask(width)
                    } else {
                        value
                    },
                )?;
            }
        }
        if array.is_some() {
            delimited(out, number, &pack)?;
        }
    } else {
        for _ in 0..count {
            match kind {
                K::Message(sub) => {
                    let mut body = Vec::new();
                    encode(sub, cdr, &mut body)?;
                    delimited(out, number, &body)?;
                }
                K::String(bound) => {
                    let length = cdr.read_length()?;
                    let raw = cdr.take(length, 1)?;
                    let bytes = if raw.is_empty() {
                        raw
                    } else {
                        raw.strip_suffix(&[0])
                            .ok_or(Error::new("missing CDR string terminator"))?
                    };
                    delimited(out, number, text(bytes, bound)?)?;
                }
                _ => return Err(Error::new("invalid field kind")),
            }
        }
    }
    Ok(())
}

fn padding(offset: usize, width: usize) -> usize {
    offset.wrapping_neg() & (width - 1)
}

fn align(out: &mut Vec<u8>, width: usize) {
    out.extend_from_slice(&[0; 7][..padding(out.len() - 4, width)]);
}

fn cdr_len(out: &mut Vec<u8>, n: usize) -> Result<()> {
    let count = u32::try_from(n).map_err(|_| Error::new("length overflow"))?;
    align(out, 4);
    out.extend_from_slice(&count.to_le_bytes());
    Ok(())
}

fn body(value: Value<'_>) -> Result<&[u8]> {
    match value {
        Value::Body(v) => Ok(v),
        Value::Number(_) => Err(Error::new("wrong protobuf wire type")),
    }
}

fn decode<'a>(
    shape: &MessageShape<'_>,
    fragments: impl IntoIterator<Item = &'a [u8]>,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<()> {
    let mut fields = vec![Vec::new(); shape.fields.len()];
    for mut input in fragments {
        while !input.is_empty() {
            let (number, wire) = field(&mut input)?;
            if let Some(values) = fields.get_mut(number - 1) {
                let field = &shape.fields[number - 1];
                let value = read_field(field.kind, &mut input, wire)
                    .map_err(|error| error.at(field.name))?;
                values.push(value);
            } else {
                skip(&mut input, number, wire, depth)?;
            }
        }
    }
    if fields.is_empty() {
        out.push(0);
    }
    for (field, values) in shape.fields.iter().zip(fields) {
        decode_field(field.kind, &values, out, depth).map_err(|error| error.at(field.name))?;
    }
    Ok(())
}

fn read_field<'a>(kind: K<'_>, input: &mut &'a [u8], wire: u8) -> Result<Value<'a>> {
    let (kind, array) = kind.parts()?;
    let expected = if matches!(kind, K::UInt8) && array.is_some() {
        2
    } else {
        kind.number().map_or(2, |(_, wire, _)| wire)
    };
    if wire != expected && !(wire == 2 && array.is_some()) {
        return Err(Error::new("wrong protobuf wire type"));
    }
    item(input, wire)
}

fn decode_field(kind: K<'_>, values: &[Value<'_>], out: &mut Vec<u8>, depth: usize) -> Result<()> {
    let (kind, array) = kind.parts()?;
    if array.is_some() && matches!(kind, K::UInt8) {
        let bytes = body(values.last().copied().unwrap_or(Value::Body(&[])))?;
        check_count(bytes.len(), array)?;
        if let Some((false, _)) = array {
            cdr_len(out, bytes.len())?;
        }
        out.extend_from_slice(bytes);
        return Ok(());
    }
    let prefix = if let Some((false, _)) = array {
        cdr_len(out, 0)?;
        Some(out.len() - 4)
    } else {
        None
    };
    let mut count = 0;
    if let Some(number) = kind.number() {
        count = decode_numbers(
            number,
            matches!(kind, K::Bool),
            array.is_some(),
            values,
            out,
        )?;
    } else if let (K::Message(sub), None) = (kind, array) {
        return decode(
            sub,
            values.iter().filter_map(|v| body(*v).ok()),
            out,
            depth + 1,
        );
    } else {
        let default = [Value::Body(&[])];
        let values = match values {
            _ if array.is_some() => values,
            [] => &default,
            [replaced @ .., last] => {
                // Without effect, but a protobuf reader refuses the message for them too.
                for &value in replaced {
                    text(body(value)?, None)?;
                }
                std::slice::from_ref(last)
            }
        };
        for &value in values {
            let bytes = body(value)?;
            count += 1;
            match kind {
                K::Message(sub) => decode(sub, [bytes], out, depth + 1)?,
                K::String(bound) => {
                    cdr_len(out, bytes.len() + 1)?;
                    out.extend_from_slice(text(bytes, bound)?);
                    out.push(0);
                }
                _ => return Err(Error::new("invalid field kind")),
            }
        }
    }
    check_count(count, array)?;
    if let Some(at) = prefix {
        out[at..at + 4].copy_from_slice(
            &u32::try_from(count)
                .map_err(|_| Error::new("length overflow"))?
                .to_le_bytes(),
        );
    }
    Ok(())
}

fn decode_numbers(
    (width, wire, signed): (usize, u8, bool),
    boolean: bool,
    repeated: bool,
    values: &[Value<'_>],
    out: &mut Vec<u8>,
) -> Result<usize> {
    let max = if boolean { 1 } else { mask(width) };
    let put = |out: &mut Vec<u8>, value: u64| {
        if value > max {
            return Err(Error::new("number outside ROS range"));
        }
        let value = if signed {
            (value >> 1) ^ (value & 1).wrapping_neg()
        } else {
            value
        };
        align(out, width);
        out.extend_from_slice(&value.to_le_bytes()[..width]);
        Ok(())
    };
    if !repeated {
        let Value::Number(v) = values.last().copied().unwrap_or(Value::Number(0)) else {
            return Err(Error::new("wrong protobuf wire type"));
        };
        put(out, v)?;
        return Ok(1);
    }
    let mut count = 0;
    for value in values {
        match value {
            Value::Number(v) => {
                put(out, *v)?;
                count += 1;
            }
            Value::Body(bytes) if wire != 0 => {
                if bytes.len() % width != 0 {
                    return Err(Error::new("truncated packed fixed-width value"));
                }
                if !bytes.is_empty() {
                    align(out, width);
                    out.extend_from_slice(bytes);
                    count += bytes.len() / width;
                }
            }
            &Value::Body(mut bytes) => {
                while !bytes.is_empty() {
                    let Value::Number(v) = item(&mut bytes, wire)? else {
                        return Err(Error::new("wrong protobuf wire type"));
                    };
                    put(out, v)?;
                    count += 1;
                }
            }
        }
    }
    Ok(count)
}
