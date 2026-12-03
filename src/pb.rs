//! Just enough of the protobuf wire format to read strings out of Antigravity's step blobs.

pub enum Val<'a> {
    Int(u64),
    Bytes(&'a [u8]),
    Fixed,
}

/// The fields of one message, in order. Stops quietly at malformed input.
pub struct Fields<'a>(&'a [u8]);

impl<'a> Iterator for Fields<'a> {
    type Item = (u64, Val<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let key = varint(&mut self.0)?;
        let val = match key & 7 {
            0 => Val::Int(varint(&mut self.0)?),
            1 => {
                self.0 = self.0.get(8..)?;
                Val::Fixed
            }
            2 => {
                let len = usize::try_from(varint(&mut self.0)?).ok()?;
                let (bytes, rest) = self.0.split_at_checked(len)?;
                self.0 = rest;
                Val::Bytes(bytes)
            }
            5 => {
                self.0 = self.0.get(4..)?;
                Val::Fixed
            }
            _ => return None,
        };
        Some((key >> 3, val))
    }
}

fn varint(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

/// Every length-delimited value of `field`.
pub fn all(msg: &[u8], field: u64) -> impl Iterator<Item = &[u8]> {
    Fields(msg).filter_map(move |(f, v)| match v {
        Val::Bytes(b) if f == field => Some(b),
        _ => None,
    })
}

/// The first length-delimited value reached by following `path`.
pub fn bytes<'a>(mut msg: &'a [u8], path: &[u64]) -> Option<&'a [u8]> {
    for &field in path {
        msg = all(msg, field).next()?;
    }
    Some(msg)
}

/// A non-blank UTF-8 string at `path`.
pub fn text<'a>(msg: &'a [u8], path: &[u64]) -> Option<&'a str> {
    std::str::from_utf8(bytes(msg, path)?)
        .ok()
        .filter(|s| !s.trim().is_empty())
}

/// A varint at `path`.
pub fn int(msg: &[u8], path: &[u64]) -> Option<u64> {
    let (&last, parents) = path.split_last()?;
    Fields(bytes(msg, parents)?).find_map(|(f, v)| match v {
        Val::Int(x) if f == last => Some(x),
        _ => None,
    })
}
