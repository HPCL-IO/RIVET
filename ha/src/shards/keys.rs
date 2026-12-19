pub const SLOTS: u16 = 16384;

pub fn crc16(data: &[u8]) -> u16 {
    data.iter().fold(0u16, |crc, &byte| {
        (0..8).fold(crc ^ (u16::from(byte) << 8), |crc, _| {
            if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            }
        })
    })
}

pub fn hash_tag(key: &[u8]) -> &[u8] {
    if let Some(start) = key.iter().position(|b| *b == b'{')
        && let Some(length) = key[start + 1..].iter().position(|b| *b == b'}')
        && length > 0
    {
        return &key[start + 1..start + 1 + length];
    }
    key
}

pub fn slot(key: &[u8]) -> u16 {
    crc16(hash_tag(key)) % SLOTS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_binascii_crc_hqx() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(crc16(b""), 0);
    }

    #[test]
    fn hashes_slots_like_the_python_service() {
        let expected: [(&[u8], u16); 15] = [
            (b"", 0),
            (b"foo", 12182),
            (b"bar", 5061),
            (b"hello", 866),
            (b"123456789", 12739),
            (b"{user1000}.following", 3443),
            (b"{user1000}.followers", 3443),
            (b"foo{}{bar}", 8363),
            (b"foo{{bar}}zap", 4015),
            (b"foo{bar}{zap}", 5061),
            (b"{}foo", 9500),
            (b"{slot-0}:value", 5782),
            (b"a{b", 13340),
            (b"x}y{z}", 8157),
            (b"\xff\x00{\xfe}", 3793),
        ];
        for (key, number) in expected {
            assert_eq!(slot(key), number, "{key:?}");
        }
    }

    #[test]
    fn selects_hash_tags() {
        assert_eq!(hash_tag(b"{a}b"), b"a");
        assert_eq!(hash_tag(b"{}b"), b"{}b");
        assert_eq!(hash_tag(b"a{b"), b"a{b");
        assert_eq!(hash_tag(b"a{{b}}"), b"{b");
    }
}
