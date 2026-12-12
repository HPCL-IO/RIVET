use bytes::Bytes;

const INVALID: &str = "ERR DUMP payload version or checksum are wrong";
const TABLE: [u64; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (if crc & 1 != 0 { 0x95ac9329ac4bc9b5 } else { 0 });
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

fn crc(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .fold(0, |c, b| (c >> 8) ^ TABLE[(c as u8 ^ b) as usize])
}

pub(super) fn encode<'a>(sources: impl Iterator<Item = &'a Bytes>) -> Bytes {
    let mut out = Vec::new();
    for source in sources {
        out.push(245);
        let n = source.len();
        if n < 64 {
            out.push(n as u8);
        } else if n < 16384 {
            out.extend_from_slice(&(0x4000 | n as u16).to_be_bytes());
        } else {
            out.push(128);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
        out.extend_from_slice(source);
    }
    out.extend_from_slice(&10u16.to_le_bytes());
    out.extend_from_slice(&crc(&out).to_le_bytes());
    out.into()
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8], &'static str> {
    let (part, rest) = data.split_at_checked(n).ok_or(INVALID)?;
    *data = rest;
    Ok(part)
}

fn length(data: &mut &[u8]) -> Result<usize, &'static str> {
    let head = take(data, 1)?[0];
    match head {
        0..=63 => Ok(head as usize),
        64..=127 => Ok((((head & 63) as usize) << 8) | take(data, 1)?[0] as usize),
        128 => Ok(u32::from_be_bytes(take(data, 4)?.try_into().unwrap()) as usize),
        129 => usize::try_from(u64::from_be_bytes(take(data, 8)?.try_into().unwrap()))
            .map_err(|_| INVALID),
        _ => Err(INVALID),
    }
}

fn decompress(mut input: &[u8], size: usize) -> Result<Bytes, &'static str> {
    let mut out = Vec::with_capacity(size);
    while !input.is_empty() {
        let token = take(&mut input, 1)?[0] as usize;
        if token < 32 {
            let n = token + 1;
            if n > size - out.len() {
                return Err(INVALID);
            }
            out.extend_from_slice(take(&mut input, n)?);
        } else {
            let mut n = token >> 5;
            if n == 7 {
                n += take(&mut input, 1)?[0] as usize;
            }
            n += 2;
            let distance = ((token & 31) << 8) + take(&mut input, 1)?[0] as usize + 1;
            if distance > out.len() || n > size - out.len() {
                return Err(INVALID);
            }
            for _ in 0..n {
                out.push(out[out.len() - distance]);
            }
        }
    }
    if out.len() != size {
        return Err(INVALID);
    }
    Ok(out.into())
}

pub(super) fn decode(payload: &Bytes) -> Result<Vec<Bytes>, &'static str> {
    if payload.len() < 10 {
        return Err(INVALID);
    }
    let (body, trailer) = payload.split_at(payload.len() - 10);
    if !(10..=15).contains(&u16::from_le_bytes(trailer[..2].try_into().unwrap()))
        || crc(&payload[..payload.len() - 8])
            != u64::from_le_bytes(trailer[2..].try_into().unwrap())
    {
        return Err(INVALID);
    }
    let mut remaining = super::MAX_CODE;
    let mut sources = Vec::new();
    let mut input = body;
    while !input.is_empty() {
        if take(&mut input, 1)? != [245] || sources.len() >= super::MAX_LIBRARIES {
            return Err(INVALID);
        }
        let compressed = input.first() == Some(&195);
        if compressed {
            take(&mut input, 1)?;
        }
        let encoded = length(&mut input)?;
        let size = if compressed {
            length(&mut input)?
        } else {
            encoded
        };
        remaining = remaining.checked_sub(size).ok_or(INVALID)?;
        let bytes = take(&mut input, encoded)?;
        sources.push(if compressed {
            decompress(bytes, size)?
        } else {
            payload.slice_ref(bytes)
        });
    }
    Ok(sources)
}
