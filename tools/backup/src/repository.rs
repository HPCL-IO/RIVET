use crate::{
    Error,
    manifest::{MANIFEST_LIMIT, Manifest, hash_id},
};

pub trait ObjectStore {
    async fn length(&self, key: &str) -> Result<Option<u64>, Error>;
    async fn put(&self, key: &str, data: Vec<u8>) -> Result<(), Error>;
    async fn read(&self, key: &str, limit: u64) -> Result<Vec<u8>, Error>;
}

#[derive(Debug, PartialEq, Eq)]
pub struct Location {
    pub bucket: String,
    pub prefix: String,
}

impl Location {
    pub fn parse(url: &str) -> Result<Self, Error> {
        let invalid = || -> Error { "expected s3://bucket/optional-prefix".into() };
        let cleaned: String = url
            .trim_start_matches(|c: char| c <= ' ')
            .chars()
            .filter(|c| !matches!(c, '\t' | '\r' | '\n'))
            .collect();
        let (scheme, rest) = cleaned.split_once(':').ok_or_else(invalid)?;
        let rest = rest
            .strip_prefix("//")
            .filter(|_| scheme.eq_ignore_ascii_case("s3"))
            .ok_or_else(invalid)?;
        let (rest, fragment) = rest.split_once('#').unwrap_or((rest, ""));
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (bucket, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let plain_host = !bucket.is_empty()
            && !bucket.contains(['@', ':', '[', ']'])
            && bucket.to_lowercase() == bucket;
        if !plain_host || !query.is_empty() || !fragment.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            prefix: path.trim_matches('/').to_owned(),
        })
    }
}

pub struct Repository<S> {
    pub store: S,
    pub prefix: String,
}

impl<S: ObjectStore> Repository<S> {
    pub fn new(store: S, prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: prefix.into(),
        }
    }

    pub fn object_key(&self, kind: &str, identifier: &str) -> Result<String, Error> {
        let identifier = hash_id(identifier)?;
        Ok([self.prefix.as_str(), kind, identifier]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("/"))
    }

    pub async fn manifest(&self, identifier: &str) -> Result<Manifest, Error> {
        let key = self.object_key("manifests", identifier)?;
        let raw = self.store.read(&key, MANIFEST_LIMIT).await?;
        Manifest::decode(identifier, &raw)
    }
}

pub mod s3 {
    use super::ObjectStore;
    use crate::Error;
    use aws_config::{
        BehaviorVersion, environment::EnvironmentVariableRegionProvider,
        meta::region::RegionProviderChain, profile::ProfileFileRegionProvider,
    };
    use aws_sdk_s3::{
        Client,
        config::Region,
        error::{DisplayErrorContext, ProvideErrorMetadata, SdkError},
        primitives::ByteStream,
    };

    pub struct S3 {
        client: Client,
        bucket: String,
    }

    fn configured_endpoint() -> bool {
        let ignored = std::env::var("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS")
            .is_ok_and(|value| value.eq_ignore_ascii_case("true"));
        !ignored
            && ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"]
                .iter()
                .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
    }

    fn describe<E, R>(error: SdkError<E, R>) -> Error
    where
        E: std::error::Error + Send + Sync + 'static,
        R: std::fmt::Debug + Send + Sync + 'static,
    {
        DisplayErrorContext(error).to_string().into()
    }

    impl S3 {
        pub async fn connect(bucket: &str, endpoint: Option<&str>) -> Self {
            let region = RegionProviderChain::first_try(EnvironmentVariableRegionProvider::new())
                .or_else(ProfileFileRegionProvider::new())
                .or_else(Region::from_static("us-east-1"));
            let shared = aws_config::defaults(BehaviorVersion::latest())
                .region(region)
                .load()
                .await;
            let mut config = aws_sdk_s3::config::Builder::from(&shared);
            if let Some(url) = endpoint {
                config = config.endpoint_url(url);
            }
            if endpoint.is_some() || configured_endpoint() {
                config = config.force_path_style(true);
            }
            Self {
                client: Client::from_conf(config.build()),
                bucket: bucket.to_owned(),
            }
        }
    }

    impl ObjectStore for S3 {
        async fn length(&self, key: &str) -> Result<Option<u64>, Error> {
            match self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
            {
                Ok(head) => Ok(Some(
                    head.content_length()
                        .and_then(|n| u64::try_from(n).ok())
                        .unwrap_or(0),
                )),
                Err(error) => {
                    let missing = error.as_service_error().is_some_and(|service| {
                        service.is_not_found()
                            || matches!(service.code(), Some("404" | "NotFound" | "NoSuchKey"))
                    }) || error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 404);
                    if missing {
                        Ok(None)
                    } else {
                        Err(describe(error))
                    }
                }
            }
        }

        async fn put(&self, key: &str, data: Vec<u8>) -> Result<(), Error> {
            let length = data.len() as u64;
            let result = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .body(ByteStream::from(data))
                .if_none_match("*")
                .send()
                .await;
            let Err(error) = result else {
                return Ok(());
            };
            let conflict = error
                .raw_response()
                .is_some_and(|response| matches!(response.status().as_u16(), 409 | 412));
            if conflict && self.length(key).await? == Some(length) {
                Ok(())
            } else {
                Err(describe(error))
            }
        }

        async fn read(&self, key: &str, limit: u64) -> Result<Vec<u8>, Error> {
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(describe)?;
            let expected = object
                .content_length()
                .and_then(|n| u64::try_from(n).ok())
                .ok_or("incomplete backup object")?;
            if expected > limit {
                return Err("backup object exceeds its size limit".into());
            }
            let ceiling = usize::try_from(limit.saturating_add(1)).unwrap_or(usize::MAX);
            let mut data = Vec::with_capacity(usize::try_from(expected).unwrap_or(0));
            let mut body = object.body;
            while data.len() < ceiling
                && let Some(chunk) = body.try_next().await?
            {
                let room = ceiling - data.len();
                data.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            if data.len() as u64 != expected {
                return Err("incomplete backup object".into());
            }
            Ok(data)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_urls_follow_urlsplit_rules() {
        assert_eq!(
            Location::parse("s3://bucket/a/b/").unwrap(),
            Location {
                bucket: "bucket".into(),
                prefix: "a/b".into()
            }
        );
        assert_eq!(
            Location::parse("S3://bucket").unwrap(),
            Location {
                bucket: "bucket".into(),
                prefix: String::new()
            }
        );
        assert_eq!(Location::parse("s3://bucket//x//").unwrap().prefix, "x");
        assert_eq!(Location::parse("s3://bucket/?#").unwrap().prefix, "");
        for bad in [
            "s3://Bucket/x",
            "s3://bucket:9000/x",
            "s3://user@bucket/x",
            "s3://[::1]/x",
            "s3:///prefix",
            "s3:bucket",
            "http://bucket/x",
            "s3://bucket/x?versioning",
            "s3://bucket/x#frag",
            "bucket",
        ] {
            assert_eq!(
                Location::parse(bad).unwrap_err().to_string(),
                "expected s3://bucket/optional-prefix",
                "{bad}"
            );
        }
    }

    struct Nothing;

    impl ObjectStore for Nothing {
        async fn length(&self, _: &str) -> Result<Option<u64>, Error> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: Vec<u8>) -> Result<(), Error> {
            Ok(())
        }
        async fn read(&self, _: &str, _: u64) -> Result<Vec<u8>, Error> {
            Err("missing".into())
        }
    }

    #[test]
    fn object_keys_join_non_empty_parts() {
        let id = "a".repeat(64);
        assert_eq!(
            Repository::new(Nothing, "team/db")
                .object_key("blocks", &id)
                .unwrap(),
            format!("team/db/blocks/{id}")
        );
        assert_eq!(
            Repository::new(Nothing, "")
                .object_key("manifests", &id)
                .unwrap(),
            format!("manifests/{id}")
        );
        assert!(
            Repository::new(Nothing, "")
                .object_key("blocks", "../x")
                .is_err()
        );
    }
}
