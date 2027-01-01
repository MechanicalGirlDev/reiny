use crate::{
    Error,
    shape::{DEPTH, Result},
};

pub(crate) fn cut<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (head, tail) = input
        .split_at_checked(n)
        .ok_or(Error::new("truncated payload"))?;
    *input = tail;
    Ok(head)
}

pub(crate) fn put_var(out: &mut Vec<u8>, mut value: u64) -> Result<()> {
    let mut buf = [0; 10];
    for (i, byte) in buf.iter_mut().enumerate() {
        *byte = (value & 127).to_le_bytes()[0];
        value >>= 7;
        if value == 0 {
            out.extend_from_slice(&buf[..=i]);
            return Ok(());
        }
        *byte |= 128;
    }
    Err(Error::new("varint overflow"))
}

fn var(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let byte = cut(input, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(Error::new("varint overflow"));
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(Error::new("varint overflow"))
}

pub(crate) fn length(n: u64) -> Result<usize> {
    usize::try_from(n).map_err(|_| Error::new("length overflow"))
}

pub(crate) fn load(bytes: &[u8], big: bool) -> u64 {
    let mut buffer = [0; 8];
    if big {
        buffer[8 - bytes.len()..].copy_from_slice(bytes);
        u64::from_be_bytes(buffer)
    } else {
        buffer[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(buffer)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Value<'a> {
    Number(u64),
    Body(&'a [u8]),
}

pub(crate) fn item<'a>(input: &mut &'a [u8], wire: u8) -> Result<Value<'a>> {
    Ok(Value::Number(match wire {
        0 => var(input)?,
        1 => load(cut(input, 8)?, false),
        5 => load(cut(input, 4)?, false),
        2 => {
            let n = length(var(input)?)?;
            return Ok(Value::Body(cut(input, n)?));
        }
        _ => return Err(Error::new("invalid protobuf wire type")),
    }))
}

pub(crate) fn field(input: &mut &[u8]) -> Result<(usize, u8)> {
    let key = var(input)?;
    if !(8..=u64::from(u32::MAX)).contains(&key) {
        return Err(Error::new("invalid protobuf field number"));
    }
    Ok((length(key >> 3)?, (key & 7).to_le_bytes()[0]))
}

pub(crate) fn skip(input: &mut &[u8], number: usize, wire: u8, depth: usize) -> Result<()> {
    if wire != 3 {
        item(input, wire)?;
        return Ok(());
    }
    if depth == DEPTH {
        return Err(Error::new("nesting limit"));
    }
    loop {
        let (n, w) = field(input)?;
        if w == 4 && n == number {
            return Ok(());
        }
        skip(input, n, w, depth + 1)?;
    }
}
