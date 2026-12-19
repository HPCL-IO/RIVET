use crate::error::{Result, invalid};

const STAGING_PREFIX: &[u8] = b"__rivet_migration__:";

pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut buffer = [0u8; N];
    getrandom::fill(&mut buffer)
        .map_err(|error| invalid(format!("random generator unavailable: {error}")))?;
    Ok(buffer)
}

pub fn staging_key() -> Result<Vec<u8>> {
    let mut key = STAGING_PREFIX.to_vec();
    for byte in random_bytes::<24>()? {
        key.extend_from_slice(format!("{byte:02x}").as_bytes());
    }
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_unique_hex_staging_keys() {
        let first = staging_key().unwrap();
        let second = staging_key().unwrap();
        assert_ne!(first, second);
        assert_eq!(first.len(), STAGING_PREFIX.len() + 48);
        assert!(
            first[STAGING_PREFIX.len()..]
                .iter()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        );
    }
}
