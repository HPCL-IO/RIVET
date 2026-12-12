use super::Fault;

/// Dot product of non-empty, equal-length little-endian IEEE 754 binary32
/// arrays. Four independent binary64 accumulators keep the reduction order
/// identical on vector and portable targets.
pub fn dot(a: &[u8], b: &[u8]) -> Result<f64, Fault> {
    if a.is_empty() || a.len() != b.len() || !a.len().is_multiple_of(4) {
        return Err(Fault::Invalid);
    }
    #[cfg(target_arch = "x86_64")]
    if a.len() >= 32 && std::is_x86_feature_detected!("avx2") {
        // SAFETY: Feature detection guards AVX2 and both slices have the
        // same validated length. The kernel uses only complete vectors.
        return finish(unsafe { avx2(a, b) }, a, b, a.len() & !15);
    }
    finish([0.; 4], a, b, 0)
}
fn finish(mut lanes: [f64; 4], a: &[u8], b: &[u8], offset: usize) -> Result<f64, Fault> {
    for (i, (x, y)) in a[offset..]
        .chunks_exact(4)
        .zip(b[offset..].chunks_exact(4))
        .enumerate()
    {
        let get = |v: &[u8]| f64::from(f32::from_le_bytes(v.try_into().unwrap()));
        lanes[i & 3] += get(x) * get(y);
    }
    let sum = (lanes[0] + lanes[1]) + (lanes[2] + lanes[3]);
    if sum.is_finite() {
        Ok(sum)
    } else {
        Err(Fault::Invalid)
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2(a: &[u8], b: &[u8]) -> [f64; 4] {
    use std::arch::x86_64::*;
    let mut lanes = _mm256_setzero_pd();
    for (x, y) in a.chunks_exact(16).zip(b.chunks_exact(16)) {
        // SAFETY: both chunks have exactly 16 readable bytes. Unaligned
        // loads accept arbitrary byte offsets inside a request frame.
        let (x, y) = unsafe {
            (
                _mm_loadu_ps(x.as_ptr().cast()),
                _mm_loadu_ps(y.as_ptr().cast()),
            )
        };
        lanes = _mm256_add_pd(lanes, _mm256_mul_pd(_mm256_cvtps_pd(x), _mm256_cvtps_pd(y)));
    }
    let mut result = [0.; 4];
    // SAFETY: the destination has four consecutive f64 slots.
    unsafe { _mm256_storeu_pd(result.as_mut_ptr(), lanes) };
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn arbitrary_alignment_and_tails_agree_bitwise() {
        let data: Vec<_> = (0..257)
            .flat_map(|i| ((i as f32 - 125.) / 11.).to_le_bytes())
            .collect();
        let mut odd = vec![1];
        odd.extend_from_slice(&data);
        for n in 1..=256 {
            let (a, b) = (&odd[1..1 + 4 * n], &data[4..4 + 4 * n]);
            assert_eq!(dot(a, b), finish([0.; 4], a, b, 0));
        }
        assert_eq!(dot(&[], &[]), Err(Fault::Invalid));
        assert_eq!(dot(&[0; 3], &[0; 3]), Err(Fault::Invalid));
        assert_eq!(dot(&[0; 8], &[0; 4]), Err(Fault::Invalid));
        let mut a = [0; 36];
        for i in [0, 8, 28, 32] {
            a[i..i + 4].copy_from_slice(&f32::NAN.to_le_bytes());
            assert_eq!(dot(&a, &a), Err(Fault::Invalid));
            a[i..i + 4].fill(0);
        }
    }

    #[inline(never)]
    fn portable(a: &[u8], b: &[u8]) -> Result<f64, Fault> {
        if a.is_empty() || a.len() != b.len() || !a.len().is_multiple_of(4) {
            return Err(Fault::Invalid);
        }
        finish([0.; 4], a, b, 0)
    }

    fn vector_bytes(dimensions: usize, offset: usize, mut state: u32) -> Vec<u8> {
        let mut result = vec![0; offset];
        for _ in 0..dimensions {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            let exponent = 118 + ((state >> 23) % 20);
            let bits = (state & 0x807f_ffff) | (exponent << 23);
            result.extend_from_slice(&bits.to_le_bytes());
        }
        result
    }

    type Dot = fn(&[u8], &[u8]) -> Result<f64, Fault>;

    fn measure(f: Dot, a: &[u8], b: &[u8], expected: u64, calls: usize) -> u128 {
        use std::{hint::black_box, time::Instant};
        let f = black_box(f);
        let mut different = 0;
        let started = Instant::now();
        for _ in 0..calls {
            let bits = f(black_box(a), black_box(b)).unwrap().to_bits();
            different |= bits ^ expected;
        }
        let elapsed = started.elapsed().as_nanos();
        assert_eq!(
            different, 0,
            "dot result changed within the measured interval"
        );
        elapsed
    }

    #[test]
    #[ignore = "run the paired throughput measurement in release mode on one CPU"]
    fn paired_dot_measurement() {
        let dimensions = [4, 8, 31, 128, 384, 768, 1536, 16384];
        let inputs = dimensions.map(|n| {
            let a = vector_bytes(n, 1, 0x7856_3412);
            let b = vector_bytes(n, 3, 0x53be_a9f1);
            let expected = portable(&a[1..], &b[3..]).unwrap().to_bits();
            assert_eq!(dot(&a[1..], &b[3..]).unwrap().to_bits(), expected);
            (a, b, expected)
        });
        let arms: [(&str, Dot); 2] = [("selected", dot), ("portable", portable)];
        for round in 0..8 {
            for slot in 0..dimensions.len() {
                let i = (slot + round) % dimensions.len();
                let n = dimensions[i];
                let (a, b, expected) = &inputs[i];
                let calls = (1 << 24) / n;
                for position in 0..2 {
                    let (name, f) = arms[(round + i + position) % 2];
                    measure(f, &a[1..], &b[3..], *expected, calls / 16);
                    let ns = measure(f, &a[1..], &b[3..], *expected, calls);
                    println!(
                        "RIVET_DOT\t{n}\t{}\t{}\t{name}\t{calls}\t{ns}\t{expected:016x}",
                        round + 1,
                        position + 1
                    );
                }
            }
        }
    }
}
