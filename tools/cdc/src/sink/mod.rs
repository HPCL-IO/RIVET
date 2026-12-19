mod conninfo;
mod kafka;
mod nats;
mod postgres;
mod webhook;

use crate::cli::{Settings, SinkKind};
use crate::event::Event;
use crate::feed::Deliver;
use anyhow::Result;

pub enum Sink {
    Webhook(webhook::Webhook),
    Postgres(postgres::Postgres),
    Kafka(kafka::Kafka),
    Nats(nats::Nats),
}

impl Sink {
    pub async fn open(settings: &Settings) -> Result<Self> {
        let target = settings.target.as_str();
        Ok(match settings.sink {
            SinkKind::Webhook => Self::Webhook(webhook::Webhook::open(target, settings.timeout)?),
            SinkKind::Postgres => Self::Postgres(
                postgres::Postgres::open(target, &settings.source, settings.timeout_seconds)
                    .await?,
            ),
            SinkKind::Kafka => Self::Kafka(kafka::Kafka::new(
                kafka::KafkaSettings::from_environment(target)?,
                &settings.topic,
                &settings.source,
                settings.timeout,
            )),
            SinkKind::Nats => {
                Self::Nats(nats::Nats::open(target, &settings.topic, settings.timeout).await?)
            }
        })
    }
}

impl Deliver for Sink {
    async fn deliver(&mut self, event: &Event) -> Result<()> {
        match self {
            Self::Webhook(sink) => sink.deliver(event).await,
            Self::Postgres(sink) => sink.deliver(event).await,
            Self::Kafka(sink) => sink.deliver(event).await,
            Self::Nats(sink) => sink.deliver(event).await,
        }
    }
}
