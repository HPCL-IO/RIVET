use super::hex;
use crate::{Error, Result, cli};
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    hmac,
};
use std::path::Path;

const KEY_BYTES: usize = 32;

struct Sealing {
    mac: hmac::Key,
    cipher: LessSafeKey,
}

pub struct Storage {
    group: Vec<u8>,
    identity: String,
    sealing: Option<Sealing>,
}

fn failed() -> Error {
    Error::unavailable("shard storage authentication failed")
}

impl Storage {
    pub fn tag(group: &str) -> Vec<u8> {
        [
            b"RIVET shard storage v1/".as_slice(),
            group.as_bytes(),
            b"/",
        ]
        .concat()
    }

    pub fn plain(group: &str) -> Self {
        Self {
            group: Self::tag(group),
            identity: "plain".to_owned(),
            sealing: None,
        }
    }

    pub fn with_key(group: &str, key: &[u8]) -> Result<Self> {
        if key.len() != KEY_BYTES {
            return Err(Error::invalid("expected a 32-byte storage key"));
        }
        let tag = Self::tag(group);
        let mac = hmac::Key::new(hmac::HMAC_SHA256, key);
        let derive = |label: &[u8]| hmac::sign(&mac, &[tag.as_slice(), label].concat());
        let cipher_key = derive(b"cipher");
        let identity = hex(derive(b"identity").as_ref());
        let cipher = LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, cipher_key.as_ref())
                .map_err(|_| Error::invalid("invalid storage cipher key"))?,
        );
        Ok(Self {
            group: tag,
            identity,
            sealing: Some(Sealing { mac, cipher }),
        })
    }

    pub fn load(group: &str, path: Option<&Path>) -> Result<Self> {
        match path {
            None => Ok(Self::plain(group)),
            Some(path) => {
                let key = std::fs::read(path).map_err(|error| cli::located(path, error))?;
                Self::with_key(group, &key)
            }
        }
    }

    pub fn identity(&self) -> &str {
        &self.identity
    }

    pub fn encrypted(&self) -> bool {
        self.sealing.is_some()
    }

    pub fn identifier(&self, key: &[u8]) -> Vec<u8> {
        match &self.sealing {
            None => key.to_vec(),
            Some(sealing) => hmac::sign(
                &sealing.mac,
                &[self.group.as_slice(), b"index/", key].concat(),
            )
            .as_ref()
            .to_vec(),
        }
    }

    fn aad(&self, purpose: &[u8]) -> Vec<u8> {
        [self.group.as_slice(), purpose].concat()
    }

    pub fn seal(&self, purpose: &[u8], plain: &[u8]) -> Vec<u8> {
        let mut nonce = [0u8; NONCE_LEN];
        if self.sealing.is_some() {
            getrandom::fill(&mut nonce).expect("the system random source is unavailable");
        }
        self.seal_with(nonce, purpose, plain)
    }

    pub fn seal_with(&self, nonce: [u8; NONCE_LEN], purpose: &[u8], plain: &[u8]) -> Vec<u8> {
        let Some(sealing) = &self.sealing else {
            return plain.to_vec();
        };
        let mut body = plain.to_vec();
        sealing
            .cipher
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(self.aad(purpose).as_slice()),
                &mut body,
            )
            .expect("AES-GCM sealing accepts any in-memory payload");
        [nonce.as_slice(), &body].concat()
    }

    pub fn open(&self, purpose: &[u8], data: &[u8]) -> Result<Vec<u8>> {
        let Some(sealing) = &self.sealing else {
            return Ok(data.to_vec());
        };
        let (nonce, body) = data.split_at_checked(NONCE_LEN).ok_or_else(failed)?;
        let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| failed())?;
        let mut body = body.to_vec();
        let plain = sealing
            .cipher
            .open_in_place(nonce, Aad::from(self.aad(purpose).as_slice()), &mut body)
            .map_err(|_| failed())?;
        Ok(plain.to_vec())
    }

    pub fn encode_object(&self, key: &[u8], image: &[u8]) -> (Vec<u8>, Vec<u8>) {
        if self.sealing.is_none() {
            return (key.to_vec(), image.to_vec());
        }
        let ident = self.identifier(key);
        let length = u32::try_from(key.len())
            .expect("keys are bounded by the request budget")
            .to_be_bytes();
        let plain = [length.as_slice(), key, image].concat();
        let sealed = self.seal(&[b"object/".as_slice(), &ident].concat(), &plain);
        (ident, sealed)
    }

    pub fn decode_object(&self, ident: &[u8], data: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        if self.sealing.is_none() {
            return Ok((ident.to_vec(), data.to_vec()));
        }
        let plain = self.open(&[b"object/".as_slice(), ident].concat(), data)?;
        let invalid = || Error::unavailable("invalid encrypted shard key");
        let (length, rest) = plain.split_first_chunk::<4>().ok_or_else(invalid)?;
        let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| invalid())?;
        let (key, image) = rest.split_at_checked(length).ok_or_else(invalid)?;
        if self.identifier(key) != ident {
            return Err(invalid());
        }
        Ok((key.to_vec(), image.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyed() -> Storage {
        Storage::with_key("g", &(0..32).collect::<Vec<u8>>()).unwrap()
    }

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    const IDENT: &str = "bdb0a3d8b2384af8b9e7e3c78e58e8abfe00ad8d6255542d174ae0d367a5ab06";
    const OBJECT: &str = "0101010101010101010101018ebc04f091ecc4b3c87b1be3a28b67b77b828a9cd6bd777d7f59a413a70c0df76f91ceebc6";
    const RECORD: &str = "010101010101010101010101d59e6ad4c8c4fc9c9bfda1a77e96d01845740da6c3fadda2";
    const EVENT: &[u8] = b"/rivet/shards/g/log/00000000000000000001";

    #[test]
    fn derives_python_identity_and_identifiers() {
        let storage = keyed();
        assert!(storage.encrypted());
        assert_eq!(
            storage.identity(),
            "3dd9d9cfe15023d076161dd1a2da82aed8dfffe72c0c6e3a7ebf29fcc01d4b2e"
        );
        assert_eq!(hex(&storage.identifier(b"user:1")), IDENT);
        assert_eq!(Storage::plain("g").identity(), "plain");
        assert_eq!(Storage::tag("g"), b"RIVET shard storage v1/g/");
    }

    #[test]
    fn seals_exactly_like_python_aesgcm() {
        let storage = keyed();
        assert_eq!(
            hex(&storage.seal_with([1; 12], EVENT, b"[\"n\",[]]")),
            RECORD
        );
        assert_eq!(storage.open(EVENT, &unhex(RECORD)).unwrap(), b"[\"n\",[]]");
        let ident = unhex(IDENT);
        let sealed = storage.seal_with(
            [1; 12],
            &[b"object/".as_slice(), &ident].concat(),
            &[&[0, 0, 0, 6][..], b"user:1", b"image-bytes"].concat(),
        );
        assert_eq!(hex(&sealed), OBJECT);
        assert_eq!(
            storage.decode_object(&ident, &unhex(OBJECT)).unwrap(),
            (b"user:1".to_vec(), b"image-bytes".to_vec())
        );
    }

    #[test]
    fn round_trips_random_nonces_and_rejects_tampering() {
        let storage = keyed();
        let (ident, sealed) = storage.encode_object(b"k", b"v");
        assert_eq!(ident, storage.identifier(b"k"));
        assert_ne!(storage.encode_object(b"k", b"v").1, sealed);
        assert_eq!(
            storage.decode_object(&ident, &sealed).unwrap(),
            (b"k".to_vec(), b"v".to_vec())
        );
        let mut tampered = sealed.clone();
        *tampered.last_mut().unwrap() ^= 1;
        let failure = storage.decode_object(&ident, &tampered).unwrap_err();
        assert_eq!(
            failure.reply(),
            b"-TRYAGAIN shard storage authentication failed\r\n"
        );
        assert!(storage.open(EVENT, b"short").is_err());
        assert!(storage.open(b"other purpose", &unhex(RECORD)).is_err());
        let other = storage.identifier(b"other");
        assert!(storage.decode_object(&other, &sealed).is_err());
        let forged = storage.seal(
            &[b"object/".as_slice(), &ident].concat(),
            &[0, 0, 0, 9, b'k'],
        );
        assert_eq!(
            storage.decode_object(&ident, &forged).unwrap_err().reply(),
            b"-TRYAGAIN invalid encrypted shard key\r\n"
        );
    }

    #[test]
    fn passes_plain_data_through() {
        let storage = Storage::plain("g");
        assert!(!storage.encrypted());
        assert_eq!(storage.identifier(b"k"), b"k");
        assert_eq!(storage.seal(b"p", b"data"), b"data");
        assert_eq!(storage.open(b"p", b"data").unwrap(), b"data");
        assert_eq!(
            storage.encode_object(b"k", b"img"),
            (b"k".to_vec(), b"img".to_vec())
        );
        assert_eq!(
            storage.decode_object(b"k", b"img").unwrap(),
            (b"k".to_vec(), b"img".to_vec())
        );
    }

    #[test]
    fn requires_a_32_byte_key() {
        assert_eq!(
            Storage::with_key("g", &[0; 31]).err().unwrap().reply(),
            b"-ERR expected a 32-byte storage key\r\n"
        );
    }
}
