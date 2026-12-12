use std::io;

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid compressed time-series chunk",
    )
}
const WIDTHS: [u32; 6] = [5, 8, 11, 15, 32, 64];

pub(in crate::server::db) struct Chunk {
    pub header: [u64; 10],
    pub bytes: Vec<u8>,
}

struct Writer {
    bytes: Vec<u8>,
    pos: usize,
}
impl Writer {
    fn put(&mut self, mut value: u64, mut bits: u32) {
        while bits > 0 {
            let slot = self.pos / 8;
            let offset = (self.pos % 8) as u32;
            let n = bits.min(8 - offset);
            if slot == self.bytes.len() {
                self.bytes.push(0)
            }
            self.bytes[slot] |= ((value & ((1 << n) - 1)) << offset) as u8;
            value >>= n;
            bits -= n;
            self.pos += n as usize;
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
    end: usize,
}
impl Reader<'_> {
    fn get(&mut self, mut bits: u32) -> io::Result<u64> {
        if bits > 64 || self.pos + bits as usize > self.end {
            return Err(invalid());
        }
        let mut value = 0;
        let mut shift = 0;
        while bits > 0 {
            let pos = self.pos % 8;
            let n = bits.min((8 - pos) as u32);
            value |= (u64::from(self.bytes[self.pos / 8] >> pos) & ((1 << n) - 1)) << shift;
            self.pos += n as usize;
            shift += n;
            bits -= n;
        }
        Ok(value)
    }
}
impl Chunk {
    pub fn encode(rows: &[(i64, f64)]) -> Self {
        let (base, first) = rows.first().copied().unwrap_or((0, 0.0));
        let mut last = base;
        let mut delta = 0;
        let mut previous = first.to_bits();
        let mut leading = 32u32;
        let mut trailing = 32u32;
        let mut bits = Writer {
            bytes: Vec::new(),
            pos: 0,
        };
        for &(t, v) in rows.iter().skip(1) {
            let next_delta = t - last;
            let change = next_delta - delta;
            if change == 0 {
                bits.put(0, 1)
            } else {
                for w in WIDTHS {
                    bits.put(1, 1);
                    if w == 64 {
                        bits.put(change as u64, 64);
                        break;
                    }
                    if (-(1i64 << (w - 1))..(1i64 << (w - 1))).contains(&change) {
                        bits.put(0, 1);
                        bits.put(change as u64, w);
                        break;
                    }
                }
            }
            let xor = previous ^ v.to_bits();
            if xor == 0 {
                bits.put(0, 1)
            } else {
                bits.put(1, 1);
                let l = xor.leading_zeros().min(31);
                let r = xor.trailing_zeros();
                let width = 64 - l - r;
                if l >= leading && r >= trailing && 64 - leading - trailing < width + 11 {
                    bits.put(0, 1);
                } else {
                    leading = l;
                    trailing = r;
                    bits.put(1, 1);
                    bits.put(u64::from(l), 5);
                    bits.put(u64::from(width - 1), 6);
                }
                bits.put(xor >> trailing, 64 - leading - trailing);
            }
            last = t;
            previous = v.to_bits();
            delta = next_delta;
        }
        let size = bits.bytes.len().next_multiple_of(8).max(8);
        bits.bytes.resize(size, 0);
        Self {
            header: [
                size as u64,
                rows.len() as u64,
                bits.pos as u64,
                first.to_bits(),
                base as u64,
                last as u64,
                delta as u64,
                previous,
                leading.into(),
                trailing.into(),
            ],
            bytes: bits.bytes,
        }
    }
    pub fn decode(
        h: [u64; 10],
        bytes: &[u8],
        mut sample: impl FnMut(i64, f64) -> io::Result<()>,
    ) -> io::Result<()> {
        let [
            size,
            count,
            end,
            mut previous,
            base,
            last,
            delta_last,
            last_value,
            _,
            _,
        ] = h;
        if size == 0
            || size != bytes.len() as u64
            || size % 8 != 0
            || end > size * 8
            || count.saturating_sub(1) > end / 2
        {
            return Err(invalid());
        }
        if count == 0 {
            return Ok(());
        }
        let mut bits = Reader {
            bytes,
            pos: 0,
            end: end as usize,
        };
        let mut t = i64::try_from(base).map_err(|_| invalid())?;
        let mut delta = 0i64;
        let mut width = 0u32;
        let mut trailing = 0;
        sample(t, f64::from_bits(previous))?;
        for _ in 1..count {
            if bits.get(1)? != 0 {
                for w in WIDTHS {
                    if w == 64 || bits.get(1)? == 0 {
                        let u = bits.get(w)?;
                        let sign = 64 - w;
                        let change = ((u << sign) as i64) >> sign;
                        delta = delta.checked_add(change).ok_or_else(invalid)?;
                        break;
                    }
                }
            }
            if delta <= 0 {
                return Err(invalid());
            }
            t = t.checked_add(delta).ok_or_else(invalid)?;
            if bits.get(1)? != 0 {
                if bits.get(1)? != 0 {
                    let leading = bits.get(5)? as u32;
                    width = bits.get(6)? as u32 + 1;
                    trailing = 64u32.checked_sub(leading + width).ok_or_else(invalid)?;
                }
                if width == 0 {
                    return Err(invalid());
                }
                previous ^= bits.get(width)? << trailing;
            }
            sample(t, f64::from_bits(previous))?;
        }
        if bits.pos != bits.end
            || t as u64 != last
            || delta as u64 != delta_last
            || previous != last_value
        {
            return Err(invalid());
        }
        Ok(())
    }
}
