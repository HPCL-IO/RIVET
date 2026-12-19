use crate::{
    store::{CacheError, Fault, MAX_VALUE, Op},
    text::key_name,
};

pub const HEADER_SIZE: usize = 24;
pub const REQUEST_MAGIC: u8 = 0x80;
pub const RESPONSE_MAGIC: u8 = 0x81;
pub const MAX_BODY: u32 = MAX_VALUE as u32 + 258;
pub const UNKNOWN_COMMAND: CacheError = CacheError {
    status: 0x81,
    message: "unsupported request",
};
pub const UNSUPPORTED_TYPE: CacheError = CacheError {
    status: 4,
    message: "unsupported request",
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub magic: u8,
    pub opcode: u8,
    pub key_length: u16,
    pub extras_length: u8,
    pub data_type: u8,
    pub status: u16,
    pub body_length: u32,
    pub opaque: u32,
    pub cas: u64,
}

impl Header {
    pub fn decode(raw: &[u8; HEADER_SIZE]) -> Self {
        Self {
            magic: raw[0],
            opcode: raw[1],
            key_length: u16::from_be_bytes([raw[2], raw[3]]),
            extras_length: raw[4],
            data_type: raw[5],
            status: u16::from_be_bytes([raw[6], raw[7]]),
            body_length: u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]),
            opaque: u32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]),
            cas: u64::from_be_bytes(raw[16..24].try_into().unwrap_or_default()),
        }
    }

    pub fn encode(&self) -> [u8; HEADER_SIZE] {
        let mut raw = [0; HEADER_SIZE];
        raw[0] = self.magic;
        raw[1] = self.opcode;
        raw[2..4].copy_from_slice(&self.key_length.to_be_bytes());
        raw[4] = self.extras_length;
        raw[5] = self.data_type;
        raw[6..8].copy_from_slice(&self.status.to_be_bytes());
        raw[8..12].copy_from_slice(&self.body_length.to_be_bytes());
        raw[12..16].copy_from_slice(&self.opaque.to_be_bytes());
        raw[16..24].copy_from_slice(&self.cas.to_be_bytes());
        raw
    }

    pub fn frame_is_valid(&self) -> bool {
        self.body_length <= MAX_BODY
            && self.body_length >= u32::from(self.key_length) + u32::from(self.extras_length)
    }
}

pub fn response(
    request: &Header,
    status: u16,
    key: &[u8],
    extra: &[u8],
    value: &[u8],
    cas: u64,
) -> Vec<u8> {
    let header = Header {
        magic: RESPONSE_MAGIC,
        opcode: request.opcode,
        key_length: key.len() as u16,
        extras_length: extra.len() as u8,
        data_type: 0,
        status,
        body_length: (extra.len() + key.len() + value.len()) as u32,
        opaque: request.opaque,
        cas,
    };
    [&header.encode()[..], extra, key, value].concat()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Get,
    GetKey,
    Gat,
    GatKey,
    Mutation(Op),
    Quit,
    FlushAll,
    Noop,
    Version,
    Stats,
}

pub fn opcode(code: u8) -> Option<(Kind, bool)> {
    use Kind::*;
    Some(match code {
        0 => (Get, false),
        1 => (Mutation(Op::Set), false),
        2 => (Mutation(Op::Add), false),
        3 => (Mutation(Op::Replace), false),
        4 => (Mutation(Op::Delete), false),
        5 => (Mutation(Op::Incr), false),
        6 => (Mutation(Op::Decr), false),
        7 => (Quit, false),
        8 => (FlushAll, false),
        9 => (Get, true),
        10 => (Noop, false),
        11 => (Version, false),
        12 => (GetKey, false),
        13 => (GetKey, true),
        14 => (Mutation(Op::Append), false),
        15 => (Mutation(Op::Prepend), false),
        16 => (Stats, false),
        17 => (Mutation(Op::Set), true),
        18 => (Mutation(Op::Add), true),
        19 => (Mutation(Op::Replace), true),
        20 => (Mutation(Op::Delete), true),
        21 => (Mutation(Op::Incr), true),
        22 => (Mutation(Op::Decr), true),
        23 => (Quit, true),
        24 => (FlushAll, true),
        25 => (Mutation(Op::Append), true),
        26 => (Mutation(Op::Prepend), true),
        28 => (Mutation(Op::Touch), false),
        29 => (Gat, false),
        30 => (Gat, true),
        35 => (GatKey, false),
        36 => (GatKey, true),
        _ => return None,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request<'a> {
    Get {
        key: &'a [u8],
        touch: Option<u32>,
        keyed: bool,
    },
    Mutation {
        op: Op,
        key: &'a [u8],
        value: &'a [u8],
        flags: u32,
        seconds: u32,
        delta: u64,
        initial: Option<u64>,
    },
    FlushAll {
        delay: u32,
    },
    Stats,
    Version,
    Noop,
    Quit,
}

fn be32(raw: &[u8]) -> Result<u32, Fault> {
    Ok(u32::from_be_bytes(
        raw.try_into().map_err(|_| Fault::Invalid)?,
    ))
}

fn be64(raw: &[u8]) -> Result<u64, Fault> {
    Ok(u64::from_be_bytes(
        raw.try_into().map_err(|_| Fault::Invalid)?,
    ))
}

pub fn parse<'a>(
    kind: Kind,
    extra: &'a [u8],
    key: &'a [u8],
    value: &'a [u8],
) -> Result<Request<'a>, Fault> {
    match kind {
        Kind::Get | Kind::GetKey | Kind::Gat | Kind::GatKey => {
            key_name(key, true)?;
            let touching = matches!(kind, Kind::Gat | Kind::GatKey);
            if !value.is_empty() || extra.len() != 4 * usize::from(touching) {
                return Err(Fault::Invalid);
            }
            Ok(Request::Get {
                key,
                touch: if touching { Some(be32(extra)?) } else { None },
                keyed: matches!(kind, Kind::GetKey | Kind::GatKey),
            })
        }
        Kind::Mutation(op) => {
            key_name(key, true)?;
            if !value.is_empty() && !op.is_store() {
                return Err(Fault::Invalid);
            }
            let (mut flags, mut seconds, mut delta, mut initial) = (0, 0, 0, None);
            match op {
                Op::Set | Op::Add | Op::Replace => {
                    if extra.len() != 8 {
                        return Err(Fault::Invalid);
                    }
                    flags = be32(&extra[..4])?;
                    seconds = be32(&extra[4..])?;
                }
                Op::Incr | Op::Decr => {
                    if extra.len() != 20 {
                        return Err(Fault::Invalid);
                    }
                    delta = be64(&extra[..8])?;
                    seconds = be32(&extra[16..])?;
                    if seconds != u32::MAX {
                        initial = Some(be64(&extra[8..16])?);
                    }
                }
                Op::Touch => seconds = be32(extra)?,
                _ if !extra.is_empty() => return Err(Fault::Invalid),
                _ => {}
            }
            Ok(Request::Mutation {
                op,
                key,
                value,
                flags,
                seconds,
                delta,
                initial,
            })
        }
        Kind::Quit | Kind::FlushAll | Kind::Noop | Kind::Version | Kind::Stats => {
            if !key.is_empty() || !value.is_empty() || (!extra.is_empty() && kind != Kind::FlushAll)
            {
                return Err(Fault::Invalid);
            }
            Ok(match kind {
                Kind::FlushAll => Request::FlushAll {
                    delay: match extra.len() {
                        0 => 0,
                        4 => be32(extra)?,
                        _ => return Err(Fault::Invalid),
                    },
                },
                Kind::Stats => Request::Stats,
                Kind::Version => Request::Version,
                Kind::Noop => Request::Noop,
                _ => Request::Quit,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(
        opcode: u8,
        key: &[u8],
        extra: &[u8],
        value: &[u8],
        opaque: u32,
        cas: u64,
    ) -> Vec<u8> {
        let header = Header {
            magic: REQUEST_MAGIC,
            opcode,
            key_length: key.len() as u16,
            extras_length: extra.len() as u8,
            data_type: 0,
            status: 0,
            body_length: (extra.len() + key.len() + value.len()) as u32,
            opaque,
            cas,
        };
        [&header.encode()[..], extra, key, value].concat()
    }

    #[test]
    fn headers_round_trip_in_network_order() {
        let frame = request(
            1,
            b"bin:key",
            &[0, 0, 0, 57, 0, 0, 0, 0],
            b"90",
            7,
            0x0102030405060708,
        );
        let header = Header::decode(frame[..HEADER_SIZE].try_into().unwrap());
        assert_eq!(
            header,
            Header {
                magic: 0x80,
                opcode: 1,
                key_length: 7,
                extras_length: 8,
                data_type: 0,
                status: 0,
                body_length: 17,
                opaque: 7,
                cas: 0x0102030405060708
            }
        );
        assert_eq!(
            &frame[..12],
            b"\x80\x01\x00\x07\x08\x00\x00\x00\x00\x00\x00\x11"
        );
        assert!(header.frame_is_valid());
        let reply = response(&header, 0, b"k", &57u32.to_be_bytes(), b"v", 9);
        assert_eq!(
            reply,
            b"\x81\x01\x00\x01\x04\x00\x00\x00\x00\x00\x00\x06\x00\x00\x00\x07\x00\x00\x00\x00\x00\x00\x00\x09\x00\x00\x00\x39kv"
        );
    }

    #[test]
    fn frame_sizes_are_bounded() {
        let mut header = Header::decode(&[0; HEADER_SIZE]);
        header.body_length = MAX_BODY;
        assert!(header.frame_is_valid());
        header.body_length = MAX_BODY + 1;
        assert!(!header.frame_is_valid());
        header.body_length = 9;
        header.key_length = 5;
        header.extras_length = 5;
        assert!(!header.frame_is_valid());
    }

    #[test]
    fn opcodes_map_to_commands_and_quiet_variants() {
        assert_eq!(opcode(0), Some((Kind::Get, false)));
        assert_eq!(opcode(9), Some((Kind::Get, true)));
        assert_eq!(opcode(13), Some((Kind::GetKey, true)));
        assert_eq!(opcode(17), Some((Kind::Mutation(Op::Set), true)));
        assert_eq!(opcode(23), Some((Kind::Quit, true)));
        assert_eq!(opcode(28), Some((Kind::Mutation(Op::Touch), false)));
        assert_eq!(opcode(36), Some((Kind::GatKey, true)));
        assert_eq!(opcode(27), None);
        assert_eq!(opcode(0x20), None);
    }

    #[test]
    fn requests_validate_extras_keys_and_values() {
        assert_eq!(
            parse(Kind::GetKey, b"", b"k", b"").ok(),
            Some(Request::Get {
                key: b"k",
                touch: None,
                keyed: true
            })
        );
        assert_eq!(
            parse(Kind::Gat, &10u32.to_be_bytes(), b"k", b"").ok(),
            Some(Request::Get {
                key: b"k",
                touch: Some(10),
                keyed: false
            })
        );
        assert!(parse(Kind::Get, b"", b"", b"").is_err());
        assert!(parse(Kind::Get, b"", b"k", b"v").is_err());
        assert!(parse(Kind::Gat, b"", b"k", b"").is_err());
        assert!(parse(Kind::Get, b"", b"bad key\x01", b"").is_ok());
        let set_extras = [&57u32.to_be_bytes()[..], &3u32.to_be_bytes()].concat();
        assert_eq!(
            parse(Kind::Mutation(Op::Set), &set_extras, b"k", b"90").ok(),
            Some(Request::Mutation {
                op: Op::Set,
                key: b"k",
                value: b"90",
                flags: 57,
                seconds: 3,
                delta: 0,
                initial: None
            })
        );
        assert!(parse(Kind::Mutation(Op::Set), b"", b"k", b"90").is_err());
        let incr = [
            &8u64.to_be_bytes()[..],
            &0u64.to_be_bytes(),
            &u32::MAX.to_be_bytes(),
        ]
        .concat();
        assert!(matches!(
            parse(Kind::Mutation(Op::Incr), &incr, b"k", b""),
            Ok(Request::Mutation {
                delta: 8,
                initial: None,
                ..
            })
        ));
        let seeded = [
            &1u64.to_be_bytes()[..],
            &97u64.to_be_bytes(),
            &0u32.to_be_bytes(),
        ]
        .concat();
        assert!(matches!(
            parse(Kind::Mutation(Op::Decr), &seeded, b"k", b""),
            Ok(Request::Mutation {
                delta: 1,
                initial: Some(97),
                seconds: 0,
                ..
            })
        ));
        assert!(parse(Kind::Mutation(Op::Incr), &seeded, b"k", b"v").is_err());
        assert!(parse(Kind::Mutation(Op::Append), b"", b"k", b"v").is_ok());
        assert!(parse(Kind::Mutation(Op::Append), b"x", b"k", b"v").is_err());
        assert!(parse(Kind::Mutation(Op::Delete), b"", b"k", b"").is_ok());
        assert!(parse(Kind::Mutation(Op::Touch), &5u32.to_be_bytes(), b"k", b"").is_ok());
        assert!(parse(Kind::Mutation(Op::Touch), b"", b"k", b"").is_err());
        assert_eq!(
            parse(Kind::FlushAll, &2u32.to_be_bytes(), b"", b"").ok(),
            Some(Request::FlushAll { delay: 2 })
        );
        assert_eq!(
            parse(Kind::FlushAll, b"", b"", b"").ok(),
            Some(Request::FlushAll { delay: 0 })
        );
        assert!(parse(Kind::FlushAll, b"ab", b"", b"").is_err());
        assert!(parse(Kind::Stats, b"", b"items", b"").is_err());
        assert!(parse(Kind::Noop, b"x", b"", b"").is_err());
        assert_eq!(
            parse(Kind::Version, b"", b"", b"").ok(),
            Some(Request::Version)
        );
        assert_eq!(parse(Kind::Quit, b"", b"", b"").ok(), Some(Request::Quit));
    }
}
