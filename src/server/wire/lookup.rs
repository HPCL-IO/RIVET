use super::Op;

const SLOTS: usize = (Op::ALL.len() * 2).next_power_of_two();
const MAX_NAME: usize = {
    let mut longest = 0;
    let mut i = 0;
    while i < Op::ALL.len() {
        let len = Op::ALL[i].name().len();
        if len > longest {
            longest = len;
        }
        i += 1;
    }
    longest
};

const fn slot(name: &[u8]) -> usize {
    let mut hash = 2_166_136_261u32;
    let mut i = 0;
    while i < name.len() {
        hash = (hash ^ name[i].to_ascii_lowercase() as u32).wrapping_mul(16_777_619);
        i += 1;
    }
    hash as usize & (SLOTS - 1)
}

static NAMES: [Op; SLOTS] = {
    let mut table = [Op::Unknown; SLOTS];
    let mut i = 0;
    while i < Op::ALL.len() {
        let op = Op::ALL[i];
        let mut index = slot(op.name().as_bytes());
        while !matches!(table[index], Op::Unknown) {
            index = (index + 1) & (SLOTS - 1);
        }
        table[index] = op;
        i += 1;
    }
    table
};

pub(super) fn parse(name: &[u8]) -> Op {
    if name.eq_ignore_ascii_case(b"GET") {
        return Op::Get;
    }
    if name.eq_ignore_ascii_case(b"SET") {
        return Op::Set;
    }
    if name.len() > MAX_NAME {
        return Op::Unknown;
    }
    let mut index = slot(name);
    loop {
        let op = NAMES[index];
        if op == Op::Unknown {
            return if name.eq_ignore_ascii_case(b"SLAVEOF") {
                Op::Replicaof
            } else {
                Op::Unknown
            };
        }
        if name.eq_ignore_ascii_case(op.name().as_bytes()) {
            return op;
        }
        index = (index + 1) & (SLOTS - 1);
    }
}
