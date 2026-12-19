use crate::event::Event;
use anyhow::{Result, bail};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Client, Url, redirect::Policy};
use std::time::Duration;

pub struct Webhook {
    client: Client,
    target: String,
    url: Option<Url>,
    authorization: Option<String>,
}

impl Webhook {
    pub fn open(target: &str, timeout: Duration) -> Result<Self> {
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(timeout)
            .read_timeout(timeout)
            .user_agent(concat!("rivet-cdc/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let authorization = std::env::var("RIVET_CDC_BEARER")
            .ok()
            .filter(|token| !token.is_empty())
            .map(|token| format!("Bearer {token}"));
        Ok(Self {
            client,
            target: target.to_owned(),
            url: None,
            authorization,
        })
    }

    fn url(&mut self) -> Result<Url> {
        if let Some(url) = &self.url {
            return Ok(url.clone());
        }
        let url = Url::parse(&self.target)?;
        self.url = Some(url.clone());
        Ok(url)
    }

    pub async fn deliver(&mut self, event: &Event) -> Result<()> {
        let url = self.url()?;
        let mut request = self
            .client
            .post(url)
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .header("Idempotency-Key", HeaderValue::from_str(&event.id)?)
            .body(event.body.clone());
        if let Some(authorization) = &self.authorization {
            request = request.header(AUTHORIZATION, HeaderValue::from_str(authorization)?);
        }
        let status = request.send().await?.status();
        if !status.is_success() {
            bail!("webhook returned HTTP {}", status.as_u16());
        }
        Ok(())
    }
}
