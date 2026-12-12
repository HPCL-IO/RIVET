use super::{ARITY, Db, Object, Op, Reply, Result, string};
use bytes::Bytes;

const P: usize = 14;
const N: usize = 1 << P;
const Q: usize = 64 - P;
const DENSE: usize = N * 6 / 8;
const INVALID: &str = "WRONGTYPE Key is not a valid HyperLogLog string value";
const CORRUPT: &str = "INVALIDOBJ Corrupted HLL object detected";

pub(super) fn hash(bytes: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4a7935bd1e995;
    let mut h = seed ^ (bytes.len() as u64).wrapping_mul(M);
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let k = u64::from_le_bytes(chunk.try_into().unwrap()).wrapping_mul(M);
        h ^= (k ^ (k >> 47)).wrapping_mul(M);
        h = h.wrapping_mul(M);
    }
    if !chunks.remainder().is_empty() {
        let mut tail = [0; 8];
        tail[..chunks.remainder().len()].copy_from_slice(chunks.remainder());
        h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(M);
    }
    h = (h ^ (h >> 47)).wrapping_mul(M);
    h ^ (h >> 47)
}

pub(super) fn simd_supported() -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        std::is_x86_feature_detected!("ssse3")
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        false
    }
}

// Four 24-bit groups expand into sixteen byte-sized ranks. The last block
// is copied into a padded local buffer so no load crosses the input slice.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "ssse3")]
unsafe fn merge_dense(data: &[u8], registers: &mut [u8]) -> Result<()> {
    use std::arch::x86_64::*;
    let shuffle = _mm_setr_epi8(0, 1, 2, -1, 3, 4, 5, -1, 6, 7, 8, -1, 9, 10, 11, -1);
    let mut valid = _mm_setzero_si128();
    for (input, out) in data.chunks_exact(12).zip(registers.chunks_exact_mut(16)) {
        let mut block = [0u8; 16];
        block[..12].copy_from_slice(input);
        // SAFETY: block and out each contain 16 accessible bytes. Unaligned
        // operations have no alignment requirement and out is exclusive.
        unsafe {
            let words = _mm_shuffle_epi8(_mm_loadu_si128(block.as_ptr().cast()), shuffle);
            let a = _mm_and_si128(words, _mm_set1_epi32(0x3f));
            let b = _mm_and_si128(_mm_slli_epi32::<2>(words), _mm_set1_epi32(0x3f00));
            let c = _mm_and_si128(_mm_slli_epi32::<4>(words), _mm_set1_epi32(0x3f0000));
            let d = _mm_and_si128(_mm_slli_epi32::<6>(words), _mm_set1_epi32(0x3f000000));
            let ranks = _mm_or_si128(_mm_or_si128(a, b), _mm_or_si128(c, d));
            valid = _mm_max_epu8(valid, ranks);
            let old = _mm_loadu_si128(out.as_ptr().cast());
            _mm_storeu_si128(out.as_mut_ptr().cast(), _mm_max_epu8(old, ranks));
        }
    }
    if _mm_movemask_epi8(_mm_cmpgt_epi8(valid, _mm_set1_epi8((Q + 1) as i8))) != 0 {
        return Err(CORRUPT);
    }
    Ok(())
}

struct Registers(Vec<u8>);

impl Registers {
    fn empty() -> Self {
        Self(vec![0; N])
    }

    fn merge(&mut self, value: &[u8], simd: bool) -> Result<()> {
        if !value.starts_with(b"HYLL") || value.len() < 16 {
            return Err(INVALID);
        }
        let data = &value[16..];
        match value[4] {
            0 if data.len() == DENSE => {
                if simd && simd_supported() {
                    #[cfg(target_arch = "x86_64")]
                    // SAFETY: the runtime check above guarantees SSSE3.
                    return unsafe { merge_dense(data, &mut self.0) };
                }
                for (i, reg) in self.0.iter_mut().enumerate() {
                    let bit = i * 6;
                    let word = u16::from(data[bit / 8])
                        | (u16::from(data.get(bit / 8 + 1).copied().unwrap_or(0)) << 8);
                    let n = ((word >> (bit % 8)) & 63) as u8;
                    if usize::from(n) > Q + 1 {
                        return Err(CORRUPT);
                    }
                    *reg = (*reg).max(n);
                }
            }
            1 => {
                let mut bytes = data.iter().copied();
                let mut index = 0;
                while let Some(b) = bytes.next() {
                    let (val, count) = match b >> 6 {
                        0 => (0, usize::from(b) + 1),
                        1 => (
                            0,
                            (usize::from(b & 63) << 8)
                                + usize::from(bytes.next().ok_or(CORRUPT)?)
                                + 1,
                        ),
                        _ => (((b >> 2) & 31) + 1, usize::from(b & 3) + 1),
                    };
                    let run = self.0.get_mut(index..index + count).ok_or(CORRUPT)?;
                    if val > 0 {
                        for r in run {
                            *r = (*r).max(val);
                        }
                    }
                    index += count;
                }
                if index != N {
                    return Err(CORRUPT);
                }
            }
            _ => return Err(INVALID),
        }
        Ok(())
    }

    fn encode(&self, sparse_limit: usize) -> Bytes {
        let mut data = Vec::with_capacity(64);
        data.extend_from_slice(b"HYLL");
        data.resize(16, 0);
        data[4] = 1;
        data[15] = 128;
        let mut i = 0;
        while i < N {
            let v = self.0[i];
            if v > 32 || data.len() > sparse_limit {
                break;
            }
            let limit = if v == 0 { N } else { 4 };
            let count = self.0[i..]
                .iter()
                .take(limit)
                .take_while(|&&x| x == v)
                .count();
            let code = count - 1;
            if v > 0 {
                data.push(128 | ((v - 1) << 2) | code as u8);
            } else if code < 64 {
                data.push(code as u8);
            } else {
                data.extend_from_slice(&[64 | (code >> 8) as u8, code as u8]);
            }
            i += count;
        }
        if i == N && data.len() <= sparse_limit {
            return data.into();
        }
        data.truncate(16);
        data[4] = 0;
        for r in self.0.chunks_exact(4) {
            let packed = u32::from(r[0])
                | (u32::from(r[1]) << 6)
                | (u32::from(r[2]) << 12)
                | (u32::from(r[3]) << 18);
            data.extend_from_slice(&packed.to_le_bytes()[..3]);
        }
        data.into()
    }

    fn count(&self) -> i64 {
        let mut hist = [0u32; Q + 2];
        for n in &self.0 {
            hist[usize::from(*n)] += 1;
        }
        let m = N as f64;
        if hist[0] as usize == N {
            return 0;
        }
        let mut x = (m - f64::from(hist[Q + 1])) / m;
        let mut tail = 1.0 - x;
        if x > 0.0 && x < 1.0 {
            let mut weight = 0.5;
            loop {
                x = x.sqrt();
                let next = tail - weight * (1.0 - x).powi(2);
                if next == tail {
                    break;
                }
                tail = next;
                weight *= 0.5;
            }
            tail /= 3.0;
        } else {
            tail = 0.0;
        }
        let mut z = m * tail;
        for n in hist[1..=Q].iter().rev() {
            z = (z + f64::from(*n)) * 0.5;
        }
        x = f64::from(hist[0]) / m;
        let mut sigma = x;
        let mut weight = 1.0;
        loop {
            x *= x;
            let next = sigma + weight * x;
            if next == sigma {
                break;
            }
            sigma = next;
            weight *= 2.0;
        }
        (0.5 / std::f64::consts::LN_2 * m * m / (z + m * sigma)).round() as i64
    }
}

fn self_test() -> Result<()> {
    for step in [1, 7, 4093] {
        let mut reference = Registers::empty();
        for i in (0..N).step_by(step) {
            reference.0[i] = (i % (Q + 2)) as u8;
        }
        for limit in [0, 3000] {
            let data = reference.encode(limit);
            for fast in [false, true] {
                let mut actual = Registers::empty();
                actual.merge(&data, fast)?;
                if actual.0 != reference.0 || actual.count() != reference.count() {
                    return Err("ERR HyperLogLog register mismatch");
                }
            }
        }
    }
    Ok(())
}

impl Db {
    pub(in crate::server) fn hll_diagnostics(
        &mut self,
        op: Op,
        a: &[Bytes],
        now: i64,
    ) -> Result<Reply> {
        use super::{SYNTAX, eq};
        if op == Op::Pfselftest {
            self_test()?;
            return Ok(Reply::ok());
        }
        let [cmd, key] = a else {
            return Err(ARITY);
        };
        if eq(cmd, b"SIMD") {
            self.hll_simd = if eq(key, b"OFF") {
                false
            } else if eq(key, b"ON") {
                if !simd_supported() {
                    return Err("ERR SIMD is not available on this CPU");
                }
                true
            } else {
                return Err(SYNTAX);
            };
            return Ok(Reply::ok());
        }
        self.expire_key(key, now);
        let value = string(self.get(key))?.ok_or("ERR The specified key does not exist")?;
        let mut regs = Registers::empty();
        regs.merge(&value, self.hll_simd)?;
        let sparse = value[4] == 1;
        if eq(cmd, b"ENCODING") {
            return Ok(Reply::Simple(if sparse { "sparse" } else { "dense" }));
        }
        if !eq(cmd, b"TODENSE") && !eq(cmd, b"GETREG") {
            return Err(SYNTAX);
        }
        if sparse {
            self.update(key, Object::string(regs.encode(0)));
        }
        if eq(cmd, b"GETREG") {
            return Ok(Reply::Array(
                regs.0.into_iter().map(|v| Reply::Int(v.into())).collect(),
            ));
        }
        Ok(Reply::Int(i64::from(sparse)))
    }
    pub(super) fn hyperloglog(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        let key = a.first().ok_or(ARITY)?;
        let mut regs = Registers::empty();
        if op == Op::Pfadd {
            let old = string(self.get(key))?;
            if let Some(old) = &old {
                regs.merge(old, self.hll_simd)?;
            }
            let mut changed = old.is_none();
            for member in &a[1..] {
                let h = hash(member, 0xadc83b19);
                let reg = &mut regs.0[(h as usize) & (N - 1)];
                let rank = (((h >> P) | (1 << Q)).trailing_zeros() + 1) as u8;
                if rank > *reg {
                    *reg = rank;
                    changed = true;
                }
            }
            if changed {
                self.update(
                    key,
                    Object::string(regs.encode(if old.as_ref().is_some_and(|v| v[4] == 0) {
                        0
                    } else {
                        self.hll_sparse_bytes
                    })),
                );
            }
            Ok(Reply::Int(i64::from(changed)))
        } else if op == Op::Pfcount && a.len() == 1 {
            let Some(value) = string(self.get(key))? else {
                return Ok(Reply::Int(0));
            };
            regs.merge(&value, self.hll_simd)?;
            if value[15] & 128 == 0 {
                return Ok(Reply::Int(i64::from_le_bytes(
                    value[8..16].try_into().unwrap(),
                )));
            }
            let count = regs.count();
            let mut encoded = value.to_vec();
            encoded[8..16].copy_from_slice(&count.to_le_bytes());
            self.update(key, Object::string(encoded.into()));
            Ok(Reply::Int(count))
        } else {
            let mut limit = self.hll_sparse_bytes;
            for k in a {
                self.expire_key(k, now);
                if let Some(val) = string(self.get(k))? {
                    regs.merge(&val, self.hll_simd)?;
                    if val[4] == 0 {
                        limit = 0;
                    }
                }
            }
            if op == Op::Pfmerge {
                self.update(key, Object::string(regs.encode(limit)));
                Ok(Reply::ok())
            } else {
                Ok(Reply::Int(regs.count()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_decoders_merge_into_existing_registers_and_check_final_rank() {
        self_test().unwrap();
        let values = Registers((0..N).map(|i| ((i * 19 + 7) % (Q + 2)) as u8).collect());
        let mut dense = values.encode(0).to_vec();
        for fast in [false, true] {
            let mut merged = Registers(vec![13; N]);
            merged.merge(&dense, fast).unwrap();
            assert!(
                merged
                    .0
                    .iter()
                    .zip(&values.0)
                    .all(|(&a, &b)| a == b.max(13))
            );
        }
        *dense.last_mut().unwrap() = 255;
        for fast in [false, true] {
            assert_eq!(Registers::empty().merge(&dense, fast), Err(CORRUPT));
        }
    }
}
