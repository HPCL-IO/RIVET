use crate::event::Event;
use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, Context, message::PublishMessage};
use std::time::Duration;

pub struct Nats {
    stream: Context,
    subject: String,
}

impl Nats {
    pub async fn open(target: &str, subject: &str, timeout: Duration) -> Result<Self> {
        let client = async_nats::ConnectOptions::new()
            .connection_timeout(timeout)
            .connect(target)
            .await
            .context("cannot connect to NATS")?;
        let mut stream = jetstream::new(client);
        stream.set_timeout(timeout);
        Ok(Self {
            stream,
            subject: subject.to_owned(),
        })
    }

    pub async fn deliver(&mut self, event: &Event) -> Result<()> {
        let message = PublishMessage::build()
            .payload(event.body.clone().into_bytes().into())
            .message_id(&event.id);
        self.stream
            .send_publish(self.subject.clone(), message)
            .await?
            .await?;
        Ok(())
    }
}
