//! Topic subscriptions

mod batch_ack_tracker;
mod batched_message_iterator;
pub mod builder;
pub mod config;
pub mod data;
mod engine;
pub(crate) mod initial_position;
pub mod message;
mod multi;
pub mod negative_ack_backoff;
mod negative_ack_tracker;
pub mod options;
pub mod topic;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    pin::Pin,
    time::Duration,
};

pub use builder::ConsumerBuilder;
use chrono::{DateTime, Utc};
pub use data::{DeadLetterPolicy, EngineMessage};
use futures::{
    future::try_join_all,
    task::{Context, Poll},
    Stream, StreamExt,
};
pub use initial_position::InitialPosition;
pub use message::Message;
use multi::MultiTopicConsumer;
pub use negative_ack_backoff::{
    MultiplierRedeliveryBackoff, MultiplierRedeliveryBackoffBuilder, NegativeAckBackoff,
};
pub use options::ConsumerOptions;
pub use topic::TopicConsumer;
use url::Url;

use crate::{
    error::{ConsumerError, Error},
    executor::Executor,
    message::proto::{command_subscribe::SubType, MessageIdData, Schema},
    proto::CommandConsumerStatsResponse,
    DeserializeMessage, Pulsar,
};

enum InnerConsumer<T: DeserializeMessage, Exe: Executor> {
    Single(TopicConsumer<T, Exe>),
    Multi(MultiTopicConsumer<T, Exe>),
}

/// the consumer is used to subscribe to a topic
///
/// ```rust,no_run
/// use pulsar::{Consumer, SubType};
/// use futures::StreamExt;
///
/// # async fn run(pulsar: pulsar::Pulsar<pulsar::TokioExecutor>) -> Result<(), pulsar::Error> {
/// # type TestData = String;
/// let mut consumer: Consumer<TestData, _> = pulsar
///     .consumer()
///     .with_topic("non-persistent://public/default/test")
///     .with_consumer_name("test_consumer")
///     .with_subscription_type(SubType::Exclusive)
///     .with_subscription("test_subscription")
///     .build()
///     .await?;
///
/// let mut counter = 0usize;
/// while let Some(Ok(msg)) = consumer.next().await {
///     consumer.ack(&msg).await?;
///     let data = match msg.deserialize() {
///         Ok(data) => data,
///         Err(e) => {
///             log::error!("could not deserialize message: {:?}", e);
///             break;
///         }
///     };
///
///     counter += 1;
///     log::info!("got {} messages", counter);
/// }
/// # Ok(())
/// # }
/// ```
pub struct Consumer<T: DeserializeMessage, Exe: Executor> {
    inner: InnerConsumer<T, Exe>,
}

impl<T: DeserializeMessage, Exe: Executor> Consumer<T, Exe> {
    /// creates a [ConsumerBuilder] from a client instance
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn builder(pulsar: &Pulsar<Exe>) -> ConsumerBuilder<Exe> {
        ConsumerBuilder::new(pulsar)
    }

    /// test that the connections to the Pulsar brokers are still valid
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn check_connection(&mut self) -> Result<(), Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.check_connection().await,
            InnerConsumer::Multi(c) => c.check_connections().await,
        }
    }

    /// get consumer stats
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_stats(&mut self) -> Result<Vec<CommandConsumerStatsResponse>, Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => Ok(vec![c.get_stats().await?]),
            InnerConsumer::Multi(c) => c.get_stats().await,
        }
    }

    /// acknowledges a single message
    ///
    /// The broker stores a batch as a whole, so it gets the ack for a batch once the application
    /// acked all its messages. If the consumer stops before that, the whole batch comes again. A
    /// message that is never acked keeps its batch in the backlog.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn ack(&mut self, msg: &Message<T>) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.ack(msg).await,
            InnerConsumer::Multi(c) => c.ack(msg).await,
        }
    }

    /// acknowledges a single message with a given ID.
    ///
    /// See [`Self::ack`] for messages of a batch. An ID that has a `batch_index` but no
    /// `batch_size` acknowledges the whole batch.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn ack_with_id(
        &mut self,
        topic: &str,
        msg_id: MessageIdData,
    ) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.ack_with_id(msg_id).await,
            InnerConsumer::Multi(c) => c.ack_with_id(topic, msg_id).await,
        }
    }

    /// acknowledges a message and all the preceding messages
    ///
    /// See [`Self::ack`] for messages of a batch. `Shared` (the default) and `KeyShared`
    /// subscriptions have no cumulative acks: this returns
    /// [`ConsumerError::CumulativeAckNotAllowed`], and the messages stay unacked.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn cumulative_ack(&mut self, msg: &Message<T>) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.cumulative_ack(msg).await,
            InnerConsumer::Multi(c) => c.cumulative_ack(msg).await,
        }
    }

    /// acknowledges a message and all the preceding messages with a given ID.
    ///
    /// See [`Self::cumulative_ack`], and [`Self::ack_with_id`] for the ID.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn cumulative_ack_with_id(
        &mut self,
        topic: &str,
        msg_id: MessageIdData,
    ) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.cumulative_ack_with_id(msg_id).await,
            InnerConsumer::Multi(c) => c.cumulative_ack_with_id(topic, msg_id).await,
        }
    }

    /// Negative acknowledgement.
    ///
    /// The message will be redelivered on the subscription after the configured negative-ack
    /// redelivery delay (60 seconds by default). If a backoff policy is configured via
    /// [`ConsumerBuilder::with_negative_ack_backoff`], the delay is computed from the message's
    /// redelivery count instead.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn nack(&mut self, msg: &Message<T>) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.nack(msg).await,
            InnerConsumer::Multi(c) => c.nack(msg).await,
        }
    }

    /// Negative acknowledgement by message ID.
    ///
    /// The message with the given ID will be redelivered on the subscription after the configured
    /// negative-ack redelivery delay (60 seconds by default). Because no redelivery count is
    /// available, a backoff policy is not applied.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn nack_with_id(
        &mut self,
        topic: &str,
        msg_id: MessageIdData,
    ) -> Result<(), ConsumerError> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.nack_with_id(msg_id).await,
            InnerConsumer::Multi(c) => c.nack_with_id(topic, msg_id).await,
        }
    }

    /// seek currently destroys the existing consumer and creates a new one
    /// this is how java and cpp pulsar client implement this feature mainly because
    /// there are many minor problems with flushing existing messages and receiving new ones
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn seek(
        &mut self,
        consumer_ids: Option<Vec<String>>,
        message_id: Option<MessageIdData>,
        timestamp: Option<u64>,
        client: Pulsar<Exe>,
    ) -> Result<(), Error> {
        let inner_consumer: InnerConsumer<T, Exe> = match &mut self.inner {
            InnerConsumer::Single(c) => {
                c.seek(message_id, timestamp).await?;
                let topic = c.topic().to_string();
                let addr = client.lookup_topic(&topic).await?;
                let config = c.config().clone();
                InnerConsumer::Single(TopicConsumer::new(client, topic, addr, config).await?)
            }
            InnerConsumer::Multi(c) => {
                c.seek(consumer_ids, message_id, timestamp).await?;
                let topics = c.topics();
                let config = c.config().clone();

                //currently, pulsar only supports seek for non partitioned topics
                let addrs =
                    try_join_all(topics.into_iter().map(|topic| client.lookup_topic(topic)))
                        .await?;

                let topic_addr_pair = c.topics.iter().cloned().zip(addrs.iter().cloned());

                let consumers = try_join_all(topic_addr_pair.map(|(topic, addr)| {
                    TopicConsumer::new(client.clone(), topic, addr, config.clone())
                }))
                .await?;

                let consumers: BTreeMap<_, _> = consumers
                    .into_iter()
                    .map(|c| (c.topic(), Box::pin(c)))
                    .collect();
                let topics: VecDeque<String> = consumers.keys().cloned().collect();
                let existing_topics = topics.clone();
                let topic_refresh = Duration::from_secs(30);
                let refresh = Box::pin(client.executor.interval(topic_refresh).map(drop));
                let namespace = c.namespace.clone();
                let config = c.config().clone();
                let topic_regex = c.topic_regex.clone();
                InnerConsumer::Multi(MultiTopicConsumer {
                    namespace,
                    topic_regex,
                    pulsar: client,
                    consumers,
                    topics,
                    existing_topics,
                    new_consumers: None,
                    refresh,
                    config,
                    disc_last_message_received: None,
                    disc_messages_received: 0,
                })
            }
        };

        self.inner = inner_consumer;
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn unsubscribe(&mut self) -> Result<(), Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.unsubscribe().await,
            InnerConsumer::Multi(c) => c.unsubscribe().await,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn close(&mut self) -> Result<(), Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.close().await,
            InnerConsumer::Multi(c) => c.close().await,
        }
    }

    /// returns the ID of the last message of each topic
    ///
    /// It is not always equal to the ID of the received message, for example because the broker
    /// sends no `batch_size`. A received message is the last one if it has the same `ledger_id` and
    /// `entry_id`, and its `batch_index.unwrap_or(-1)` is at least the `batch_index` of this ID. If
    /// the broker has no message, the `ledger_id` and the `entry_id` are `u64::MAX`.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_last_message_id(&mut self) -> Result<Vec<MessageIdData>, Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => Ok(vec![c.get_last_message_id().await?]),
            InnerConsumer::Multi(c) => c.get_last_message_id().await,
        }
    }

    /// returns the list of topics this consumer is subscribed on
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn topics(&self) -> Vec<String> {
        match &self.inner {
            InnerConsumer::Single(c) => vec![c.topic()],
            InnerConsumer::Multi(c) => c.existing_topics(),
        }
    }

    /// returns a list of broker URLs this consumer is connnected to
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn connections(&mut self) -> Result<Vec<Url>, Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => Ok(vec![c.connection().await?.url().clone()]),
            InnerConsumer::Multi(c) => {
                let v = c
                    .consumers
                    .values_mut()
                    .map(|c| c.connection())
                    .collect::<Vec<_>>();

                let mut connections = try_join_all(v).await?;
                Ok(connections
                    .drain(..)
                    .map(|conn| conn.url().clone())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect())
            }
        }
    }

    /// returns the consumer's configuration options
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn options(&self) -> &ConsumerOptions {
        match &self.inner {
            InnerConsumer::Single(c) => &c.config.options,
            InnerConsumer::Multi(c) => &c.config.options,
        }
    }

    /// returns the consumer's dead letter policy options
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn dead_letter_policy(&self) -> Option<&DeadLetterPolicy> {
        match &self.inner {
            InnerConsumer::Single(c) => c.dead_letter_policy.as_ref(),
            InnerConsumer::Multi(c) => c.config.dead_letter_policy.as_ref(),
        }
    }

    /// returns the consumer's subscription name
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn subscription(&self) -> &str {
        match &self.inner {
            InnerConsumer::Single(c) => &c.config.subscription,
            InnerConsumer::Multi(c) => &c.config.subscription,
        }
    }

    /// returns the consumer's subscription type
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn sub_type(&self) -> SubType {
        match &self.inner {
            InnerConsumer::Single(c) => c.config.sub_type,
            InnerConsumer::Multi(c) => c.config.sub_type,
        }
    }

    /// returns the consumer's batch size
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn batch_size(&self) -> Option<u32> {
        match &self.inner {
            InnerConsumer::Single(c) => c.config.batch_size,
            InnerConsumer::Multi(c) => c.config.batch_size,
        }
    }

    /// returns the consumer's name
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn consumer_name(&self) -> Option<&str> {
        match &self.inner {
            InnerConsumer::Single(c) => &c.config.consumer_name,
            InnerConsumer::Multi(c) => &c.config.consumer_name,
        }
        .as_ref()
        .map(|s| s.as_str())
    }

    /// returns the consumer's list of ids
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn consumer_id(&self) -> Vec<u64> {
        match &self.inner {
            InnerConsumer::Single(c) => vec![c.consumer_id],
            InnerConsumer::Multi(c) => c.consumers.values().map(|c| c.consumer_id).collect(),
        }
    }

    /// returns the consumer's redelivery delay
    ///
    /// if messages are not acknowledged before this delay, they will be sent
    /// again on the subscription
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn unacked_message_redelivery_delay(&self) -> Option<Duration> {
        match &self.inner {
            InnerConsumer::Single(c) => c.config.unacked_message_redelivery_delay,
            InnerConsumer::Multi(c) => c.config.unacked_message_redelivery_delay,
        }
    }

    /// returns the date of the last message reception
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn last_message_received(&self) -> Option<DateTime<Utc>> {
        match &self.inner {
            InnerConsumer::Single(c) => c.last_message_received(),
            InnerConsumer::Multi(c) => c.last_message_received(),
        }
    }

    /// returns the current number of messages received
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn messages_received(&self) -> u64 {
        match &self.inner {
            InnerConsumer::Single(c) => c.messages_received(),
            InnerConsumer::Multi(c) => c.messages_received(),
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    //Returns the current message schema
    pub async fn get_schema(
        &mut self,
        topic: &str,
        version: Option<Vec<u8>>,
    ) -> Result<Option<Schema>, Error> {
        match &mut self.inner {
            InnerConsumer::Single(c) => c.get_schema(version).await,
            InnerConsumer::Multi(c) => c.get_schema(topic, version).await,
        }
    }
}

//TODO: why does T need to be 'static?
impl<T: DeserializeMessage + 'static, Exe: Executor> Stream for Consumer<T, Exe> {
    type Item = Result<Message<T>, Error>;

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.inner {
            InnerConsumer::Single(c) => Pin::new(c).poll_next(cx),
            InnerConsumer::Multi(c) => Pin::new(c).poll_next(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        iter,
        time::{Instant, SystemTime, UNIX_EPOCH},
    };

    use futures::{
        future::{select, Either},
        StreamExt,
    };
    use log::LevelFilter;
    use regex::Regex;
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    use tokio::time::timeout;

    use super::*;
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    use crate::executor::TokioExecutor;
    use crate::{
        consumer::initial_position::InitialPosition, producer, proto, tests::TEST_LOGGER,
        Error as PulsarError, Payload, Pulsar, SerializeMessage,
    };

    #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
    pub struct TestData {
        topic: String,
        msg: u32,
    }

    #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
    pub struct TestMessageMetadata {
        properties: HashMap<String, String>,
        partition_key: Option<String>,
        ordering_key: Option<Vec<u8>>,
        event_time: Option<u64>,
    }

    impl SerializeMessage for &TestData {
        fn serialize_message(input: Self) -> Result<producer::Message, Error> {
            let payload = serde_json::to_vec(&input).map_err(|e| Error::Custom(e.to_string()))?;
            Ok(producer::Message {
                payload,
                ..Default::default()
            })
        }
    }

    impl DeserializeMessage for TestData {
        type Output = Result<TestData, serde_json::Error>;

        fn deserialize_message(payload: &Payload) -> Self::Output {
            serde_json::from_slice(&payload.data)
        }
    }

    const DEFAULT_RECV_TIMEOUT: Duration = Duration::from_secs(5);

    async fn recv_within<T>(
        c: &mut Consumer<T, TokioExecutor>,
        dur: Duration,
    ) -> Result<Message<T>, String>
    where
        T: DeserializeMessage + 'static,
    {
        match tokio::time::timeout(dur, c.next()).await {
            Err(_) => Err(format!("timed out waiting for next() after {:?}", dur)),
            Ok(None) => Err("stream ended (None) while waiting for a message".into()),
            Ok(Some(Err(e))) => Err(format!("consumer error: {e:?}")),
            Ok(Some(Ok(m))) => Ok(m),
        }
    }

    pub static MULTI_LOGGER: crate::tests::SimpleLogger = crate::tests::SimpleLogger {
        tag: "multi_consumer",
    };
    const RECOVERY_TIMEOUT: Duration = Duration::from_secs(15);

    /// Receives messages until `expected` arrives, acking the copies of `duplicate` met on the
    /// way: Pulsar is at-least-once, a message can be redelivered by the reconnection and by the
    /// nack.
    async fn recv_expected_skipping(
        consumer: &mut Consumer<TestData, TokioExecutor>,
        expected: &TestData,
        duplicate: &TestData,
    ) {
        let deadline = tokio::time::Instant::now() + RECOVERY_TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = recv_within(consumer, left).await.unwrap();
            let data = msg.deserialize().unwrap();
            if &data == expected {
                return;
            }
            assert_eq!(&data, duplicate, "unexpected message");
            consumer.ack(&msg).await.unwrap();
        }
    }

    /// Makes the writer of the connection of the consumer fail, as a failed write would: further
    /// sends fail. The connection error is left for the engines sharing the connection to take.
    async fn kill_writer(consumer: &mut Consumer<TestData, TokioExecutor>) {
        let connection = connection_of(consumer).await;
        connection.sender().simulate_writer_failure();
    }

    /// The connection of a consumer. During a reconnection, it is the new one.
    async fn connection_of(
        consumer: &mut Consumer<TestData, TokioExecutor>,
    ) -> std::sync::Arc<crate::connection::Connection<TokioExecutor>> {
        let InnerConsumer::Single(single) = &mut consumer.inner else {
            panic!("expected a single topic consumer");
        };
        single.connection().await.unwrap()
    }

    async fn consumer_with(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        subscription: &str,
        sub_type: SubType,
    ) -> Consumer<TestData, TokioExecutor> {
        client
            .consumer()
            .with_topic(topic)
            .with_subscription(subscription)
            .with_subscription_type(sub_type)
            .build()
            .await
            .unwrap()
    }

    pub(super) fn test_data(topic: &str, msg: u32) -> TestData {
        TestData {
            topic: topic.to_owned(),
            msg,
        }
    }

    /// Two consumers and a producer share one connection whose writer dies. One engine takes the
    /// connection error, the other consumer nacks right away: no engine dies or loops on the dead
    /// connection, the nacked message is redelivered and both streams keep working.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn nack_redelivered_with_consumers_sharing_a_dead_connection() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let suffix = rand::random::<u16>();
        let topic_a = format!("nack_shared_a_{suffix}");
        let topic_b = format!("nack_shared_b_{suffix}");

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let mut consumer_a = consumer_with(&client, &topic_a, "sub_a", SubType::Shared).await;
        let mut consumer_b = consumer_with(&client, &topic_b, "sub_b", SubType::Shared).await;
        // a producer on the same client keeps the connection (and its socket) alive
        let mut producer = client
            .producer()
            .with_topic(&topic_a)
            .build()
            .await
            .unwrap();

        let data_a = test_data("a", 1);
        let data_b = test_data("b", 1);
        producer
            .send_non_blocking(&data_a)
            .await
            .unwrap()
            .await
            .unwrap();
        client.send(&topic_b, &data_b).await.unwrap().await.unwrap();

        let msg_a = recv_within(&mut consumer_a, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        let msg_b = recv_within(&mut consumer_b, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data_a, msg_a.deserialize().unwrap());
        assert_eq!(data_b, msg_b.deserialize().unwrap());

        consumer_a.ack(&msg_a).await.unwrap();
        kill_writer(&mut consumer_a).await;
        consumer_b.nack(&msg_b).await.unwrap();

        let redelivered = recv_within(&mut consumer_b, RECOVERY_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data_b, redelivered.deserialize().unwrap());
        consumer_b.ack(&redelivered).await.unwrap();

        // both streams still work
        let other_client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let data_a2 = test_data("a", 2);
        let data_b2 = test_data("b", 2);
        other_client
            .send(&topic_a, &data_a2)
            .await
            .unwrap()
            .await
            .unwrap();
        other_client
            .send(&topic_b, &data_b2)
            .await
            .unwrap()
            .await
            .unwrap();
        let msg = recv_within(&mut consumer_a, RECOVERY_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data_a2, msg.deserialize().unwrap());
        // the reconnection of engine b and the nack can both redeliver `data_b`
        recv_expected_skipping(&mut consumer_b, &data_b2, &data_b).await;
    }

    /// An ack sent after the connection died is not lost: once the consumer reconnected, the
    /// broker has no message left pending on the subscription (a duplicate delivery to the
    /// consumer would be fine, but the test does not read the stream, so it never acks one).
    #[tokio::test]
    #[cfg(feature = "admin-api")]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn ack_after_connection_died_is_not_lost() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!("ack_failed_send_{}", rand::random::<u16>());
        let subscription = "ack_failed_send";

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let mut consumer = consumer_with(&client, &topic, subscription, SubType::Shared).await;
        let data = test_data("ack", 1);
        client.send(&topic, &data).await.unwrap().await.unwrap();
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data, msg.deserialize().unwrap());

        kill_writer(&mut consumer).await;
        consumer.ack(&msg).await.unwrap();

        let stats_url =
            format!("http://127.0.0.1:8080/admin/v2/persistent/public/default/{topic}/stats");
        let start = std::time::Instant::now();
        loop {
            let stats: serde_json::Value = reqwest::get(&stats_url)
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let backlog = stats["subscriptions"][subscription]["msgBacklog"].as_i64();
            if backlog == Some(0) {
                break;
            }
            assert!(
                start.elapsed() < RECOVERY_TIMEOUT,
                "the broker still has the message pending: {stats}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// With an Exclusive subscription, the reconnection must not be stuck on `ConsumerBusy`
    /// because the old consumer stays attached to the broker through the connection that a
    /// producer of the same client keeps open: the dead connection is closed.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn exclusive_consumer_resubscribes_without_consumer_busy() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!("nack_exclusive_{}", rand::random::<u16>());

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let mut consumer = consumer_with(&client, &topic, "exclusive", SubType::Exclusive).await;
        let data = test_data("exclusive", 1);
        // same client: the producer keeps the consumer's connection open
        let mut producer = client.producer().with_topic(&topic).build().await.unwrap();
        producer
            .send_non_blocking(&data)
            .await
            .unwrap()
            .await
            .unwrap();
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data, msg.deserialize().unwrap());

        let InnerConsumer::Single(single) = &mut consumer.inner else {
            panic!("expected a single topic consumer");
        };
        let old_connection = single.connection().await.unwrap();
        kill_writer(&mut consumer).await;
        consumer.nack(&msg).await.unwrap();

        // the broker holds the new subscription for about 5 s while the old consumer is attached,
        // so the timeout is only generous to avoid hanging; what matters is that the dead
        // connection (and its socket) was closed, which is what releases the old consumer
        let redelivered = recv_within(&mut consumer, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(data, redelivered.deserialize().unwrap());
        assert!(
            old_connection.sender().is_shut_down(),
            "the dead connection was left open, the old consumer stays attached to the broker"
        );
    }

    /// When the broker closes the consumer and the reconnection fails (the topic was deleted and
    /// its namespace does not auto-create topics), the application gets the error from `next()`
    /// and then the end of the stream, not a stream that stays silent.
    #[tokio::test]
    #[cfg(feature = "admin-api")]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn failed_reconnection_is_reported_then_the_stream_ends() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let suffix = rand::random::<u16>();
        let namespace = format!("public/no_autocreate_{suffix}");
        let topic = format!("persistent://{namespace}/reconnect_fails");
        let admin = "http://127.0.0.1:8080/admin/v2";
        let http = reqwest::Client::new();

        let ok = |res: reqwest::Response| {
            assert!(res.status().is_success(), "admin call failed: {res:?}");
        };
        ok(http
            .put(format!("{admin}/namespaces/{namespace}"))
            .send()
            .await
            .unwrap());
        ok(http
            .post(format!("{admin}/namespaces/{namespace}/autoTopicCreation"))
            .json(&serde_json::json!({"allowAutoTopicCreation": false}))
            .send()
            .await
            .unwrap());
        ok(http
            .put(format!("{admin}/persistent/{}/reconnect_fails", namespace))
            .send()
            .await
            .unwrap());

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let mut consumer = consumer_with(&client, &topic, "reconnect_fails", SubType::Shared).await;

        ok(http
            .delete(format!(
                "{admin}/persistent/{}/reconnect_fails?force=true",
                namespace
            ))
            .send()
            .await
            .unwrap());

        let res = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next())
            .await
            .expect("no error reported by next()");
        assert!(
            matches!(res, Some(Err(_))),
            "expected an error, got {res:?}"
        );
        let res = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next())
            .await
            .expect("the stream did not end after the error");
        assert!(res.is_none(), "expected the end of the stream, got {res:?}");
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn multi_consumer() {
        let _result = log::set_logger(&MULTI_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";

        let topic_n: u16 = rand::random();
        let topic1 = format!("multi_consumer_a_{topic_n}");
        let topic2 = format!("multi_consumer_b_{topic_n}");

        let data1 = TestData {
            topic: "a".to_owned(),
            msg: 1,
        };
        let data2 = TestData {
            topic: "a".to_owned(),
            msg: 2,
        };
        let data3 = TestData {
            topic: "b".to_owned(),
            msg: 3,
        };
        let data4 = TestData {
            topic: "b".to_owned(),
            msg: 4,
        };

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        try_join_all(vec![
            client.send(&topic1, &data1),
            client.send(&topic1, &data2),
            client.send(&topic2, &data3),
            client.send(&topic2, &data4),
        ])
        .await
        .unwrap();

        let builder = client
            .consumer()
            .with_subscription_type(SubType::Shared)
            // get earliest messages
            .with_options(ConsumerOptions {
                initial_position: InitialPosition::Earliest,
                ..Default::default()
            });

        let mut consumer_1: Consumer<TestData, _> = builder
            .clone()
            .with_subscription("consumer_1")
            .with_consumer_name("consumer_1")
            .with_topics([&topic1, &topic2])
            .with_subscription_type(SubType::Exclusive)
            .build()
            .await
            .unwrap();

        assert!(&consumer_1.check_connection().await.is_ok());
        let receive_queue_size = consumer_1.options().receiver_queue_size;
        assert_eq!(receive_queue_size, None);

        let mut consumer_2: Consumer<TestData, _> = builder
            .clone()
            .with_subscription("consumer_2")
            .with_topic_regex(Regex::new(&format!("multi_consumer_[ab]_{topic_n}")).unwrap())
            .build()
            .await
            .unwrap();

        let expected: HashSet<_> = vec![data1, data2, data3, data4].into_iter().collect();
        for consumer in [&mut consumer_1, &mut consumer_2].iter_mut() {
            let connected_topics = consumer.topics();
            debug!(
                "connected topics for {}: {:?}",
                consumer.subscription(),
                connected_topics
            );
            assert_eq!(connected_topics.len(), 2);
            assert!(connected_topics.iter().any(|t| t.ends_with(&topic1)));
            assert!(connected_topics.iter().any(|t| t.ends_with(&topic2)));

            let mut received = HashSet::new();
            while let Some(message) = timeout(Duration::from_secs(1), consumer.next())
                .await
                .unwrap()
            {
                let msg = message.unwrap();
                received.insert(msg.deserialize().unwrap());
                if received.len() == 2 {
                    consumer
                        .ack_with_id(msg.topic.as_str(), msg.message_id.id)
                        .await
                        .unwrap();
                } else {
                    consumer.ack(&msg).await.unwrap();
                }
                if received.len() == 4 {
                    break;
                }
            }
            assert_eq!(expected, received);
            assert_eq!(consumer.messages_received(), 4);
            assert!(consumer.last_message_received().is_some());
        }

        let stats = consumer_1.get_stats().await.unwrap();
        assert_eq!(stats.len(), 2);
        for stat in stats {
            assert_eq!(stat.consumer_name().to_string(), "consumer_1");
        }

        let data5 = TestData {
            topic: "c".to_owned(),
            msg: 5,
        };
        let data6 = TestData {
            topic: "c".to_owned(),
            msg: 6,
        };
        try_join_all(vec![
            client.send(&topic1, &data5),
            client.send(&topic1, &data6),
        ])
        .await
        .unwrap();
        let mut latest_msg = None;
        for i in 0..2 {
            let msg = recv_within(&mut consumer_1, DEFAULT_RECV_TIMEOUT).await;
            println!("consumer_1 receive {}: {:?}", i, msg);
            latest_msg = Some(msg.unwrap());
        }
        let r = consumer_1.cumulative_ack(&latest_msg.unwrap()).await;
        assert!(r.is_ok());
        consumer_1.close().await.unwrap();

        let data6 = TestData {
            topic: "d".to_owned(),
            msg: 7,
        };
        client.send(&topic1, &data6).await.unwrap();

        // recreate consumer_1
        consumer_1 = builder
            .clone()
            .with_subscription("consumer_1")
            .with_consumer_name("consumer_1")
            .with_topics([&topic1])
            .with_subscription_type(SubType::Shared)
            .build::<TestData>()
            .await
            .unwrap();
        let msg = recv_within(&mut consumer_1, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(data6, msg.deserialize().unwrap());

        // cleanup
        for consumer in [&mut consumer_1, &mut consumer_2].iter_mut() {
            consumer.unsubscribe().await.unwrap();
            consumer.close().await.unwrap();
        }

        // verify unsubscribe worked
        let consumer_1_exclusive = builder
            .clone()
            .with_subscription("consumer_1")
            .with_consumer_name("consumer_1")
            .with_topics([&topic1, &topic2])
            .with_subscription_type(SubType::Exclusive)
            .build::<TestData>()
            .await;
        assert!(consumer_1_exclusive.is_ok());
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn consumer_zero_receiver_queue_size() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!(
            "consumer_zero_receiver_queue_size_{}",
            rand::random::<u16>()
        );

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();
        let consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(&topic)
            .with_subscription("dropped_ack")
            .with_subscription_type(SubType::Shared)
            // get earliest messages
            .with_options(
                ConsumerOptions::default()
                    .with_receiver_queue_size(0)
                    .with_initial_position(InitialPosition::Earliest),
            )
            .build()
            .await
            .unwrap();
        let size = consumer.options().receiver_queue_size.unwrap();
        assert_eq!(size, 1000);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn consumer_dropped_with_lingering_acks() {
        use rand::{distributions::Alphanumeric, Rng};
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";

        let topic = format!(
            "consumer_dropped_with_lingering_acks_{}",
            rand::random::<u16>()
        );

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        let message = TestData {
            topic: iter::repeat(())
                .map(|()| rand::thread_rng().sample(Alphanumeric) as char)
                .take(8)
                .collect(),
            msg: 1,
        };

        client.send(&topic, &message).await.unwrap().await.unwrap();
        println!("producer sends done");

        {
            println!("creating consumer");
            let mut consumer: Consumer<TestData, _> = client
                .consumer()
                .with_topic(&topic)
                .with_subscription("dropped_ack")
                .with_subscription_type(SubType::Shared)
                // get earliest messages
                .with_options(
                    ConsumerOptions::default()
                        .with_receiver_queue_size(2000)
                        .with_initial_position(InitialPosition::Earliest),
                )
                .build()
                .await
                .unwrap();

            println!("created consumer");
            let receive_queue_size = consumer.options().receiver_queue_size;
            assert_eq!(receive_queue_size, Some(2000));

            // consumer.next().await
            let msg: Message<TestData> = timeout(Duration::from_secs(1), consumer.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            println!("got message: {:?}", msg.payload);
            assert_eq!(
                message,
                msg.deserialize().unwrap(),
                "we probably receive a message from a previous run of the test"
            );
            consumer.ack(&msg).await.unwrap();
        }

        {
            println!("creating second consumer. The message should have been acked");
            let mut consumer: Consumer<TestData, _> = client
                .consumer()
                .with_topic(&topic)
                .with_consumer_name("dropped_ack")
                .with_subscription("dropped_ack")
                .with_subscription_type(SubType::Shared)
                .with_options(ConsumerOptions {
                    initial_position: InitialPosition::Earliest,
                    ..Default::default()
                })
                .build()
                .await
                .unwrap();

            println!("created second consumer");
            assert!(consumer.check_connection().await.is_ok());
            let stats = consumer.get_stats().await.unwrap();
            assert_eq!(stats.len(), 1);
            for stat in stats {
                assert_eq!(stat.consumer_name().to_string(), "dropped_ack");
            }

            // the message has already been acked, so we should not receive anything
            let res: Result<_, tokio::time::error::Elapsed> =
                tokio::time::timeout(Duration::from_secs(1), consumer.next()).await;
            let is_err = res.is_err();
            if let Ok(val) = res {
                let msg = val.unwrap().unwrap();
                println!("got message: {:?}", msg.payload);
                // cleanup for the next test
                consumer.ack(&msg).await.unwrap();
                // we should not receive a different message anyway
                assert_eq!(message, msg.deserialize().unwrap());
            }

            assert!(
                is_err,
                "waiting for a message should have timed out, since we already acknowledged the \
                 only message in the queue"
            );
            // clean up
            consumer.unsubscribe().await.unwrap();
            consumer.close().await.unwrap();
        }
    }

    /// Produces `count` messages, numbered from 0, to a new topic.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn topic_with_messages(
        client: &Pulsar<TokioExecutor>,
        prefix: &str,
        count: u32,
        batch_size: Option<u32>,
    ) -> String {
        let topic = format!("{prefix}_{}", rand::random::<u32>());
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(crate::ProducerOptions {
                batch_size,
                block_queue_if_full: true,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for msg in 0..count {
            let message = test_data(&topic, msg);
            receipts.push(producer.send_non_blocking(&message).await.unwrap());
        }
        if batch_size.is_some() {
            producer.send_batch().await.unwrap();
        }
        futures::future::try_join_all(receipts).await.unwrap();
        topic
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn new_consumer(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        sub_type: SubType,
        receiver_queue_size: u32,
        unacked_resend_delay: Option<Duration>,
    ) -> Consumer<TestData, TokioExecutor> {
        client
            .consumer()
            .with_topic(topic)
            .with_subscription("sub")
            .with_subscription_type(sub_type)
            .with_options(
                ConsumerOptions::default()
                    .with_receiver_queue_size(receiver_queue_size)
                    .with_initial_position(InitialPosition::Earliest),
            )
            .with_unacked_message_resend_delay(unacked_resend_delay)
            .build()
            .await
            .unwrap()
    }

    /// Waits until the broker reports `expected` for a field of the subscription's stats.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn wait_for_stat(
        topic: &str,
        stat: impl Fn(&serde_json::Value) -> Option<u64>,
        expected: u64,
    ) {
        let mut last = None;
        // the client waits 5 s before it subscribes again to a topic that was still closing
        for _ in 0..150 {
            last = stat(&crate::test_utils::subscription_stats(topic, "sub").await);
            if last == Some(expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the broker still reports {last:?} after 15 s, expected {expected}");
    }

    /// Receives 3 messages of 50 with a receive queue of 5, and waits until the queue is full.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn consumer_with_full_receive_queue(
        client: &Pulsar<TokioExecutor>,
        prefix: &str,
    ) -> (
        String,
        Consumer<TestData, TokioExecutor>,
        Vec<Message<TestData>>,
    ) {
        let topic = topic_with_messages(client, prefix, 50, None).await;
        let mut consumer = new_consumer(client, &topic, SubType::Exclusive, 5, None).await;
        let mut received = Vec::new();
        for _ in 0..3 {
            received.push(
                recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                    .await
                    .unwrap(),
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        (topic, consumer, received)
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn full_receive_queue_does_not_delay_acks_and_close() {
        let client = crate::test_utils::new_pulsar().await;
        let (topic, mut consumer, received) =
            consumer_with_full_receive_queue(&client, "full_queue_acks").await;

        for msg in &received {
            consumer.ack(msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 47).await;

        timeout(Duration::from_secs(5), consumer.close())
            .await
            .expect("close() waits for the receive queue")
            .unwrap();
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_are_sent_when_a_consumer_with_a_full_receive_queue_is_dropped() {
        let client = crate::test_utils::new_pulsar().await;
        let (topic, mut consumer, received) =
            consumer_with_full_receive_queue(&client, "full_queue_drop").await;

        for msg in &received {
            consumer.ack(msg).await.unwrap();
        }
        drop(consumer);
        wait_for_stat(&topic, |s| Some(s["consumers"].as_array()?.len() as u64), 0).await;

        let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 1000, None).await;
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(msg.deserialize().unwrap().msg, 3);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dropped_consumer_with_unacked_resend_delay_leaves_the_broker() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "dropped_resend_delay", 5, None).await;

        let delay = Some(Duration::from_secs(60));
        let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 1000, delay).await;
        for _ in 0..5 {
            recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
        }
        drop(consumer);
        wait_for_stat(&topic, |s| Some(s["consumers"].as_array()?.len() as u64), 0).await;

        // the unacked messages are available again, without waiting for the delay
        let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 1000, delay).await;
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(msg.deserialize().unwrap().msg, 0);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn resend_ticker_stops_with_the_dropped_consumer() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("resend_ticker_{}", rand::random::<u32>());
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };

        // the first consumer opens the connection, whose tasks stay
        drop(new_consumer(&client, &topic, SubType::Exclusive, 1000, None).await);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let before = tasks();

        let delay = Some(Duration::from_secs(60));
        for _ in 0..5 {
            drop(new_consumer(&client, &topic, SubType::Shared, 1000, delay).await);
        }
        for _ in 0..50 {
            if tasks() <= before {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "{} tasks still run 5 s after the consumers were dropped, {before} before",
            tasks()
        );
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn small_receive_queue_delivers_large_batches_once_and_in_order() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "full_queue_batches", 200, Some(50)).await;

        let delay = Some(Duration::from_secs(60));
        let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 5, delay).await;
        for expected in 0..200 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
            consumer.ack(&msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
        assert!(
            timeout(Duration::from_millis(500), consumer.next())
                .await
                .is_err(),
            "a message was delivered twice"
        );
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_of_a_partly_delivered_batch_do_not_lose_the_rest() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "partial_batch", 50, Some(50)).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 5, None).await;
        for _ in 0..3 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            consumer.ack(&msg).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(consumer);
        wait_for_stat(&topic, |s| Some(s["consumers"].as_array()?.len() as u64), 0).await;

        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        for expected in 0..50 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acked_messages_of_a_partly_delivered_batch_are_not_resent() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "partial_batch_resend", 50, Some(50)).await;
        // the batch takes longer than the resend delay, one receive queue does not
        let delay = Some(Duration::from_secs(2));
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 5, delay).await;
        for expected in 0..50 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
            tokio::time::sleep(Duration::from_millis(100)).await;
            consumer.ack(&msg).await.unwrap();
        }
        assert!(
            recv_within(&mut consumer, Duration::from_secs(1))
                .await
                .is_err(),
            "an acked message was sent again"
        );
    }

    /// Sends the numbers as one batch.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn send_batch(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        numbers: std::ops::Range<u32>,
    ) {
        let mut producer = client
            .producer()
            .with_topic(topic)
            .with_options(crate::ProducerOptions {
                batch_size: Some(numbers.len() as u32),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for msg in numbers {
            let message = test_data(topic, msg);
            receipts.push(producer.send_non_blocking(&message).await.unwrap());
        }
        try_join_all(receipts).await.unwrap();
    }

    /// A consumer that gets nacked messages again at once.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn batch_consumer(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        sub_type: SubType,
    ) -> ConsumerBuilder<TokioExecutor> {
        client
            .consumer()
            .with_topic(topic)
            .with_subscription("sub")
            .with_subscription_type(sub_type)
            .with_nack_redelivery_delay(Duration::ZERO)
            .with_options(
                ConsumerOptions::default().with_initial_position(InitialPosition::Earliest),
            )
    }

    /// Receives `count` messages, makes sure that no more come, and returns them with their
    /// numbers.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn recv_exactly(
        consumer: &mut Consumer<TestData, TokioExecutor>,
        count: usize,
    ) -> (Vec<u32>, Vec<Message<TestData>>) {
        let mut messages = Vec::new();
        while messages.len() < count {
            // a reconnection can take longer than the default
            let msg = recv_within(consumer, RECOVERY_TIMEOUT).await;
            messages.push(msg.unwrap_or_else(|e| panic!("message {}: {e}", messages.len())));
        }
        let more = recv_within(consumer, Duration::from_millis(700)).await;
        let number = |msg: &Message<TestData>| msg.deserialize().unwrap().msg;
        assert_eq!(more.ok().as_ref().map(number), None, "one more message");
        (messages.iter().map(number).collect(), messages)
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn ack_of_one_message_does_not_lose_the_rest_of_its_batch() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_ack", 3, Some(3)).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        let (_, messages) = recv_exactly(&mut consumer, 3).await;
        consumer.ack(&messages[0]).await.unwrap();
        consumer.close().await.unwrap();
        drop(consumer);

        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        let (numbers, messages) = recv_exactly(&mut consumer, 3).await;
        assert_eq!(numbers, [0, 1, 2]);
        for index in [2, 0, 1] {
            // time for a wrong ack to arrive
            tokio::time::sleep(Duration::from_millis(300)).await;
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 1).await;
            // both ways to ack count for the same batch
            let id = messages[index].message_id().clone();
            match index {
                0 => consumer.ack_with_id(&topic, id).await.unwrap(),
                _ => consumer.ack(&messages[index]).await.unwrap(),
            }
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn nacked_message_of_a_batch_comes_back_alone() {
        let client = crate::test_utils::new_pulsar().await;
        for sub_type in [SubType::Shared, SubType::Exclusive] {
            let topic = topic_with_messages(&client, "batch_nack", 3, Some(3)).await;
            let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, sub_type)
                .build()
                .await
                .unwrap();
            let (_, messages) = recv_exactly(&mut consumer, 3).await;
            consumer.ack(&messages[0]).await.unwrap();
            consumer.ack(&messages[1]).await.unwrap();
            // the last word on this message counts
            consumer.nack(&messages[1]).await.unwrap();

            let (numbers, messages) = recv_exactly(&mut consumer, 2).await;
            assert_eq!(numbers, [1, 2]);
            consumer.ack(&messages[1]).await.unwrap();
            consumer.nack(&messages[0]).await.unwrap();

            let (numbers, messages) = recv_exactly(&mut consumer, 1).await;
            assert_eq!(numbers, [1]);
            consumer.ack(&messages[0]).await.unwrap();
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn only_the_nacked_message_of_a_batch_goes_to_the_dead_letter_topic() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_dead_letter", 3, Some(3)).await;
        let dead_letter_topic = format!("{topic}_dlq");
        let mut dead_letters =
            new_consumer(&client, &dead_letter_topic, SubType::Shared, 1000, None).await;
        let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, SubType::Shared)
            .with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: 2,
                dead_letter_topic,
            })
            .build()
            .await
            .unwrap();
        let (_, messages) = recv_exactly(&mut consumer, 3).await;
        consumer.ack(&messages[0]).await.unwrap();
        consumer.ack(&messages[2]).await.unwrap();
        consumer.nack(&messages[1]).await.unwrap();
        let (_, messages) = recv_exactly(&mut consumer, 1).await;
        consumer.nack(&messages[0]).await.unwrap();

        assert_eq!(recv_exactly(&mut dead_letters, 1).await.0, [1]);
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn cumulative_ack_inside_a_batch_acks_only_what_comes_before() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_cumulative", 3, Some(3)).await;
        // the next batch is the first entry of a new ledger, the one after it is not
        crate::test_utils::unload_topic("public", "default", &topic).await;
        send_batch(&client, &topic, 3..6).await;
        send_batch(&client, &topic, 6..9).await;

        for (acked, backlog, rest) in [(4, 2, 3..9), (7, 1, 6..9)] {
            let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 1000, None).await;
            let count = if acked == 4 { 9 } else { 6 };
            let (numbers, messages) = recv_exactly(&mut consumer, count).await;
            let index = numbers.iter().position(|number| *number == acked).unwrap();
            consumer.cumulative_ack(&messages[index]).await.unwrap();
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), backlog).await;
            consumer.close().await.unwrap();
            drop(consumer);

            let mut consumer = new_consumer(&client, &topic, SubType::Exclusive, 1000, None).await;
            let (numbers, messages) = recv_exactly(&mut consumer, rest.len()).await;
            assert_eq!(numbers, Vec::from_iter(rest));
            if acked == 7 {
                consumer.cumulative_ack(&messages[2]).await.unwrap();
                wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
            }
            consumer.close().await.unwrap();
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn cumulative_ack_on_a_shared_subscription_is_an_error() {
        let client = crate::test_utils::new_pulsar().await;
        for sub_type in [SubType::Shared, SubType::KeyShared] {
            let topic = topic_with_messages(&client, "no_cumulative", 1, None).await;
            let mut consumer = new_consumer(&client, &topic, sub_type, 1000, None).await;
            let (_, messages) = recv_exactly(&mut consumer, 1).await;
            let id = messages[0].message_id().clone();
            for result in [
                consumer.cumulative_ack(&messages[0]).await,
                consumer.cumulative_ack_with_id(&topic, id).await,
            ] {
                match result {
                    Err(ConsumerError::CumulativeAckNotAllowed(of)) => assert_eq!(of, sub_type),
                    other => panic!("{sub_type:?}: {other:?}"),
                }
            }
            // the consumer goes on
            consumer.ack(&messages[0]).await.unwrap();
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn resend_delay_brings_back_only_the_unacked_messages_of_a_batch() {
        let client = crate::test_utils::new_pulsar().await;
        for (sub_type, cumulative) in [(SubType::Shared, false), (SubType::Exclusive, true)] {
            let topic = topic_with_messages(&client, "batch_resend", 3, Some(3)).await;
            let delay = Some(Duration::from_secs(1));
            let mut consumer = new_consumer(&client, &topic, sub_type, 1000, delay).await;
            for _ in 0..3 {
                let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                    .await
                    .unwrap();
                match (msg.deserialize().unwrap().msg, cumulative) {
                    (0, false) | (1, false) => consumer.ack(&msg).await.unwrap(),
                    (1, true) => consumer.cumulative_ack(&msg).await.unwrap(),
                    _ => {}
                }
            }

            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, 2);
            consumer.ack(&msg).await.unwrap();
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
            assert!(recv_within(&mut consumer, Duration::from_secs(2))
                .await
                .is_err());
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_partly_acked_batch_comes_back_after_a_reconnection() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_reconnect", 3, Some(3)).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        let (_, messages) = recv_exactly(&mut consumer, 3).await;
        consumer.ack(&messages[0]).await.unwrap();
        crate::test_utils::unload_topic("public", "default", &topic).await;
        // the broker still sends the whole batch again
        consumer.ack(&messages[1]).await.unwrap();

        let (numbers, messages) = recv_exactly(&mut consumer, 3).await;
        assert_eq!(numbers, [0, 1, 2]);
        for msg in &messages {
            consumer.ack(msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_reader_can_seek_back_into_a_batch_that_it_read_in_part() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_reader_seek", 5, Some(5)).await;
        let mut reader = client
            .reader()
            .with_topic(&topic)
            .with_subscription("sub")
            .with_options(
                ConsumerOptions::default().with_initial_position(InitialPosition::Earliest),
            )
            .into_reader::<TestData>()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for _ in 0..3 {
            let msg = timeout(DEFAULT_RECV_TIMEOUT, reader.next()).await.unwrap();
            ids.push(msg.unwrap().unwrap().message_id().clone());
        }
        reader.seek(Some(ids[0].clone()), None).await.unwrap();

        let mut numbers = Vec::new();
        while numbers.len() < 7 {
            let msg = timeout(RECOVERY_TIMEOUT, reader.next()).await.unwrap();
            numbers.push(msg.unwrap().unwrap().deserialize().unwrap().msg);
        }
        // the reader still held the last two
        assert_eq!(numbers, [3, 4, 0, 1, 2, 3, 4]);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_that_takes_over_gets_the_whole_batch() {
        let client = crate::test_utils::new_pulsar().await;
        // Pulsar 2.11 uses the priority of a consumer only on a partition
        let partitioned = format!("batch_failover_{}", rand::random::<u32>());
        crate::test_utils::create_partitioned_topic("public", "default", &partitioned, 1).await;
        let topic = format!("{partitioned}-partition-0");
        send_batch(&client, &topic, 0..3).await;
        let failover = |priority_level| {
            batch_consumer(&client, &topic, SubType::Failover).with_options(ConsumerOptions {
                priority_level: Some(priority_level),
                initial_position: InitialPosition::Earliest,
                ..Default::default()
            })
        };
        let mut second: Consumer<TestData, _> = failover(1).build().await.unwrap();
        let (_, messages) = recv_exactly(&mut second, 3).await;
        second.ack(&messages[0]).await.unwrap();

        // the broker prefers this one, until it stops
        let mut first: Consumer<TestData, _> = failover(0).build().await.unwrap();
        assert_eq!(recv_exactly(&mut first, 3).await.0, [0, 1, 2]);
        first.close().await.unwrap();

        // in the meantime the position of the subscription can change, so all of it comes again
        let (numbers, messages) = recv_exactly(&mut second, 3).await;
        assert_eq!(numbers, [0, 1, 2]);
        for msg in &messages {
            second.ack(msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    /// Sends the numbers with a key each: 0, 1, 2... of `keys`, over and over.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn send_with_keys(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        numbers: std::ops::Range<u32>,
        keys: u32,
    ) {
        let mut producer = client.producer().with_topic(topic).build().await.unwrap();
        for msg in numbers {
            let receipt = producer
                .create_message()
                .with_content(&test_data(topic, msg))
                .with_key(format!("key-{}", msg % keys))
                .send_non_blocking()
                .await
                .unwrap();
            receipt.await.unwrap();
        }
    }

    /// Receives and acks messages until `expected` different ones came, and then none for a
    /// second. Returns their numbers.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn recv_all(
        consumer: &mut Consumer<TestData, TokioExecutor>,
        expected: usize,
    ) -> Vec<u32> {
        let mut numbers = Vec::new();
        let mut different = HashSet::new();
        loop {
            let complete = different.len() >= expected;
            let wait = if complete {
                Duration::from_secs(1)
            } else {
                RECOVERY_TIMEOUT
            };
            let Ok(msg) = recv_within(consumer, wait).await else {
                return numbers;
            };
            consumer.ack(&msg).await.unwrap();
            let number = msg.deserialize().unwrap().msg;
            different.insert(number);
            numbers.push(number);
        }
    }

    /// The next message, and whether it is from the first consumer.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn recv_from_either(
        first: &mut Consumer<TestData, TokioExecutor>,
        second: &mut Consumer<TestData, TokioExecutor>,
    ) -> (Message<TestData>, bool) {
        tokio::select! {
            msg = recv_within(first, RECOVERY_TIMEOUT) => (msg.unwrap(), true),
            msg = recv_within(second, RECOVERY_TIMEOUT) => (msg.unwrap(), false),
        }
    }

    /// As `testOrderingWhenAddingConsumers` and `testMessageDeliveredFromDrainingHashes` of the
    /// Java client, for a consumer that leaves.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn key_shared_keeps_the_order_of_each_key_when_a_consumer_leaves() {
        const KEYS: u32 = 20;
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("key_shared_order_{}", rand::random::<u32>());
        let mut leaves = new_consumer(&client, &topic, SubType::KeyShared, 1000, None).await;
        let mut stays = new_consumer(&client, &topic, SubType::KeyShared, 1000, None).await;
        send_with_keys(&client, &topic, 0..3 * KEYS, KEYS).await;

        let (mut unacked, mut acked) = (Vec::new(), Vec::new());
        for _ in 0..3 * KEYS {
            let (msg, from_leaves) = recv_from_either(&mut leaves, &mut stays).await;
            let number = msg.deserialize().unwrap().msg;
            if from_leaves {
                unacked.push(number);
            } else {
                stays.ack(&msg).await.unwrap();
                acked.push(number);
            }
        }
        let keys = |numbers: &[u32]| HashSet::<u32>::from_iter(numbers.iter().map(|n| n % KEYS));
        assert!(!unacked.is_empty() && !acked.is_empty(), "one has all keys");
        assert!(
            keys(&unacked).is_disjoint(&keys(&acked)),
            "a key went to both consumers: {unacked:?} and {acked:?}"
        );

        // the consumer that leaves holds messages of its keys, and more of them come
        send_with_keys(&client, &topic, 3 * KEYS..5 * KEYS, KEYS).await;
        drop(leaves);
        // later messages must wait for these. Pulsar 2.11.4 also needs a new message: without one
        // it sometimes forgets to send the others again.
        wait_for_stat(&topic, |s| Some(s["consumers"].as_array()?.len() as u64), 1).await;
        send_with_keys(&client, &topic, 5 * KEYS..6 * KEYS, KEYS).await;

        let mut received = acked;
        let missing = 6 * KEYS as usize - received.len();
        received.extend(recv_all(&mut stays, missing).await);
        for key in 0..KEYS {
            let of_key: Vec<_> = received
                .iter()
                .copied()
                .filter(|n| n % KEYS == key)
                .collect();
            let sent: Vec<_> = (0..6).map(|round| round * KEYS + key).collect();
            assert_eq!(of_key, sent, "messages of key {key}");
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    /// The broker sends everything again that is not acked. The client must not deliver the copies
    /// that it holds from before, or each key goes back: 3, 4, 5, 3, 4, 5. As
    /// `testOrderingAfterReconnects` of the Java client. The small receive queue is full, and one
    /// more message waits for room.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn messages_come_once_and_in_order_after_a_reconnection() {
        const KEYS: u32 = 3;
        let client = crate::test_utils::new_pulsar().await;
        let case = |sub_type, receiver_queue_size| {
            let client = client.clone();
            async move {
                let topic = format!("ordered_reconnect_{}", rand::random::<u32>());
                let mut consumer =
                    new_consumer(&client, &topic, sub_type, receiver_queue_size, None).await;
                send_with_keys(&client, &topic, 0..60, KEYS).await;
                // the consumer holds all of them
                wait_for_stat(&topic, |s| s["msgOutCounter"].as_u64(), 60).await;
                crate::test_utils::unload_topic("public", "default", &topic).await;
                let consumers =
                    |s: &serde_json::Value| Some(s["consumers"].as_array()?.len() as u64);
                wait_for_stat(&topic, consumers, 1).await;
                connection_of(&mut consumer).await;

                let received = recv_all(&mut consumer, 60).await;
                for key in 0..KEYS {
                    let of_key = |n: &u32| n % KEYS == key;
                    assert_eq!(
                        received.iter().copied().filter(of_key).collect::<Vec<_>>(),
                        (0..60).filter(of_key).collect::<Vec<_>>(),
                        "{sub_type:?}, receive queue of {receiver_queue_size}"
                    );
                }
            }
        };
        futures::join!(
            case(SubType::KeyShared, 1000),
            case(SubType::KeyShared, 5),
            case(SubType::Exclusive, 1000),
            case(SubType::Failover, 1000),
        );
    }

    /// The application goes on during the reconnection, with messages from before. The broker must
    /// have the acks for them before it sends messages again.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_reconnection_does_not_send_a_busy_application_back() {
        let case = |sub_type| async move {
            // the cases must not share a connection
            let client = crate::test_utils::new_pulsar().await;
            // One read of the broker. Pulsar 2.11.4 sometimes stops after the first one, until the
            // topic gets a new message.
            let topic = topic_with_messages(&client, "busy_reconnect", 100, None).await;
            let mut consumer = new_consumer(&client, &topic, sub_type, 1000, None).await;
            let mut received = Vec::new();
            loop {
                // Copies come right after the reconnection. But Pulsar 3.2.4 sometimes does not
                // answer the new subscription, if it checks the old connection while that one
                // closes. The client tries again after the operation timeout of 30 s.
                let done = received.last() == Some(&99);
                let wait = Duration::from_secs(if done { 1 } else { 45 });
                let Ok(msg) = recv_within(&mut consumer, wait).await else {
                    break;
                };
                received.push(msg.deserialize().unwrap().msg);
                if received.len() == 20 {
                    kill_writer(&mut consumer).await;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                consumer.ack(&msg).await.unwrap();
                if received.last() == Some(&99) {
                    // the engine answers after the reconnection
                    connection_of(&mut consumer).await;
                }
            }

            // the message that the application had in hand can come twice in a row
            assert!(received.is_sorted(), "{sub_type:?} goes back: {received:?}");
            received.dedup();
            assert_eq!(received, Vec::from_iter(0..100));
        };
        futures::join!(case(SubType::KeyShared), case(SubType::Exclusive));
    }

    /// The application goes on with the messages that it holds while no broker has the topic. Once
    /// one has it, they come again, so the application gets nothing until the new subscription.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn held_messages_come_until_a_broker_has_the_topic_again() {
        use crate::test_utils::{encode, lookup_answer, Answer, FakeBroker};
        use proto::command_lookup_topic_response::LookupType;
        use std::sync::atomic::{AtomicBool, Ordering};

        let has_topic = std::sync::Arc::new(AtomicBool::new(true));
        let lookups_work = has_topic.clone();
        let broker = FakeBroker::start(move |connection, command| {
            if let Some(lookup) = &command.lookup_topic {
                if !lookups_work.load(Ordering::SeqCst) {
                    let mut answer =
                        lookup_answer(lookup.request_id, LookupType::Failed, "", false);
                    let response = answer.command.lookup_topic_response.as_mut().unwrap();
                    response.error = Some(proto::ServerError::ServiceNotReady as i32);
                    return Answer::Bytes(encode(answer));
                }
            }
            if command.subscribe.is_some() && connection > 0 {
                // the new subscription is slow
                return Answer::Bytes(vec![]);
            }
            let Some(flow) = &command.flow else {
                return Answer::Usual;
            };
            let message = |entry_id| {
                encode(crate::message::Message {
                    command: proto::BaseCommand {
                        r#type: proto::base_command::Type::Message as i32,
                        message: Some(proto::CommandMessage {
                            consumer_id: flow.consumer_id,
                            message_id: MessageIdData {
                                ledger_id: 1,
                                entry_id,
                                ..Default::default()
                            },
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    payload: Some(Ok(Payload {
                        metadata: Default::default(),
                        data: serde_json::to_vec(&test_data("topic", entry_id as u32)).unwrap(),
                    })),
                })
            };
            Answer::Bytes((0..3).flat_map(message).collect())
        })
        .await;
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_operation_retry_options(crate::OperationRetryOptions {
                retry_delay: Duration::from_millis(100),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut consumer = consumer_with(&client, "topic", "sub", SubType::Shared).await;
        let number = |msg: Message<TestData>| msg.deserialize().unwrap().msg;
        let first = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        assert_eq!(number(first.unwrap()), 0);

        has_topic.store(false, Ordering::SeqCst);
        kill_writer(&mut consumer).await;
        while broker.commands(|c| c.lookup_topic.clone()).len() < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let held = recv_within(&mut consumer, Duration::from_secs(1)).await;
        assert_eq!(
            number(held.expect("nothing while no broker has the topic")),
            1
        );

        has_topic.store(true, Ordering::SeqCst);
        while broker.commands(|c| c.subscribe.clone()).len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let too_late = recv_within(&mut consumer, Duration::from_millis(500)).await;
        assert_eq!(too_late.ok().map(number), None, "the broker sends it again");
    }

    /// The engine handles the first ack, finds the connection dead, and the others wait.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_batch_that_is_acked_during_a_reconnection_is_done() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "batch_acked_late", 3, Some(3)).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        let (_, messages) = recv_exactly(&mut consumer, 3).await;
        kill_writer(&mut consumer).await;
        for msg in &messages {
            consumer.ack(msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
        assert!(recv_within(&mut consumer, Duration::from_millis(700))
            .await
            .is_err());
    }

    /// The broker does not send them again.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_reconnection_does_not_lose_the_messages_of_a_non_persistent_topic() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!(
            "non-persistent://public/default/reconnect_{}",
            rand::random::<u32>()
        );
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 5, None).await;
        send_batch(&client, &topic, 0..10).await;
        send_batch(&client, &topic, 10..20).await;
        // the answer comes after the messages, on the same connection
        consumer.check_connection().await.unwrap();

        kill_writer(&mut consumer).await;
        while !connection_of(&mut consumer).await.is_valid() {}

        let numbers = recv_exactly(&mut consumer, 20).await.0;
        assert_eq!(numbers, Vec::from_iter(0..20));
    }

    /// The application never answers for one message, or it nacks it once in between. As
    /// `testSendDLQTriggerByAckTimeOutAndNeAck` of the C++ client.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_message_that_is_never_acked_goes_to_the_dead_letter_topic() {
        let client = crate::test_utils::new_pulsar().await;
        let case = |sub_type, batch_size, nack_second: bool| {
            let client = client.clone();
            async move {
                let topic = topic_with_messages(&client, "resend_dead_letter", 3, batch_size).await;
                let dead_letter_topic = format!("{topic}_dlq");
                let mut dead_letters =
                    new_consumer(&client, &dead_letter_topic, SubType::Shared, 1000, None).await;
                let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, sub_type)
                    .with_unacked_message_resend_delay(Some(Duration::from_secs(1)))
                    .with_dead_letter_policy(DeadLetterPolicy {
                        max_redeliver_count: 3,
                        dead_letter_topic,
                    })
                    .build()
                    .await
                    .unwrap();

                let mut deliveries = Vec::new();
                loop {
                    let (msg, delivered) = recv_from_either(&mut consumer, &mut dead_letters).await;
                    let number = msg.deserialize().unwrap().msg;
                    if !delivered {
                        assert_eq!(number, 1);
                        break;
                    }
                    if number != 1 {
                        consumer.ack(&msg).await.unwrap();
                        continue;
                    }
                    deliveries.push(msg.redelivery_count());
                    if nack_second && msg.redelivery_count() == 1 {
                        consumer.nack(&msg).await.unwrap();
                    }
                }
                let case = format!("{sub_type:?}, batch {batch_size:?}, nack {nack_second}");
                assert_eq!(deliveries, [0, 1, 2], "{case}");
                recv_exactly(&mut dead_letters, 0).await;
                wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
            }
        };
        futures::join!(
            case(SubType::Shared, None, false),
            case(SubType::Shared, Some(3), false),
            case(SubType::Shared, Some(3), true),
            case(SubType::KeyShared, None, false),
            case(SubType::KeyShared, None, true),
        );
    }

    /// As `testNegativeAcksWithBackoff` of the Java client. The resend delay is shorter than the
    /// longest nack delay, and it must not bring the message back earlier.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_nack_delay_grows_with_each_redelivery_up_to_its_limit() {
        let client = crate::test_utils::new_pulsar().await;
        let case = |sub_type, batch_size| {
            let client = client.clone();
            async move {
                let topic = topic_with_messages(&client, "nack_backoff", 2, batch_size).await;
                let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, sub_type)
                    .with_unacked_message_resend_delay(Some(Duration::from_secs(2)))
                    .with_negative_ack_backoff(
                        MultiplierRedeliveryBackoff::builder()
                            .min_delay(Duration::from_millis(400))
                            .max_delay(Duration::from_millis(2600))
                            .multiplier(3.0)
                            .build()
                            .unwrap(),
                    )
                    .build()
                    .await
                    .unwrap();
                let (_, messages) = recv_exactly(&mut consumer, 2).await;
                consumer.ack(&messages[0]).await.unwrap();

                let mut msg = messages.into_iter().nth(1).unwrap();
                // three times as long each time, but the last two would be 3600 and 10800. The
                // upper bounds are wide, because a busy broker adds to the delay.
                for (count, delay) in [
                    (1, 400..2600),
                    (2, 1200..10800),
                    (3, 2600..10800),
                    (4, 2600..10800),
                ] {
                    let nacked = Instant::now();
                    consumer.nack(&msg).await.unwrap();
                    msg = recv_within(&mut consumer, RECOVERY_TIMEOUT).await.unwrap();
                    let waited = nacked.elapsed().as_millis();
                    assert_eq!(msg.redelivery_count(), count);
                    assert!(
                        delay.contains(&waited),
                        "{sub_type:?}, batch {batch_size:?}: redelivery {count} after {waited} ms"
                    );
                }
                consumer.ack(&msg).await.unwrap();
                wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
            }
        };
        futures::join!(
            case(SubType::Shared, None),
            case(SubType::Shared, Some(2)),
            case(SubType::KeyShared, None),
        );
    }

    /// The application gets an error for each, and then the message after them. There are more of
    /// them than the consumer asks for at once, so each must give its permit back.
    #[tokio::test]
    #[cfg(all(
        feature = "lz4",
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn messages_that_cannot_be_decompressed_do_not_stop_the_next_one() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("bad_compression_{}", rand::random::<u32>());
        let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, SubType::Shared)
            .with_batch_size(5)
            .build()
            .await
            .unwrap();
        let address = client.lookup_topic(&topic).await.unwrap();
        let connection = client.manager.get_connection(&address).await.unwrap();
        let producer_id = rand::random();
        let producer = connection
            .sender()
            .create_producer(topic.clone(), producer_id, None, Default::default())
            .await
            .unwrap();
        for sequence_id in 0..20 {
            let message = producer::ProducerMessage {
                payload: b"no lz4 block".to_vec(),
                compression: Some(proto::CompressionType::Lz4 as i32),
                uncompressed_size: Some(100),
                ..Default::default()
            };
            let name = producer.producer_name.clone();
            let sender = connection.sender();
            let receipt = sender.send(producer_id, name, sequence_id, message, true);
            receipt.await.unwrap().await.unwrap();
        }
        send_batch(&client, &topic, 20..21).await;

        for _ in 0..20 {
            let error = recv_within(&mut consumer, RECOVERY_TIMEOUT).await.err();
            let error = error.expect("a message that cannot be decompressed");
            assert!(error.contains("Decompression failed"), "{error}");
        }
        let (numbers, messages) = recv_exactly(&mut consumer, 1).await;
        assert_eq!(numbers, [20]);
        consumer.ack(&messages[0]).await.unwrap();
        // a client that can decompress them can still get them
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 20).await;
    }

    /// What a consumer gets for a message with this payload.
    #[cfg(all(
        any(feature = "flate2", feature = "snap"),
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn receive_compressed(
        compression: proto::CompressionType,
        data: &'static [u8],
        uncompressed_size: u32,
    ) -> Result<String, String> {
        use crate::test_utils::{encode, Answer, FakeBroker};

        let broker = FakeBroker::start(move |_, command| match &command.flow {
            Some(flow) => Answer::Bytes(encode(crate::message::Message {
                command: message_command(flow.consumer_id, 1),
                payload: Some(Ok(Payload {
                    metadata: proto::MessageMetadata {
                        compression: Some(compression as i32),
                        uncompressed_size: Some(uncompressed_size),
                        ..Default::default()
                    },
                    data: data.to_vec(),
                })),
            })),
            None => Answer::Usual,
        })
        .await;
        let builder = Pulsar::builder(&broker.url, TokioExecutor);
        let client: Pulsar<_> = builder.build().await.unwrap();
        let mut consumer: Consumer<String, _> = batch_consumer(&client, "topic", SubType::Shared)
            .build()
            .await
            .unwrap();

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await?;
        Ok(msg.deserialize().unwrap())
    }

    /// The Java client ends the stream without an end marker. The first bytes are from
    /// `TestJavaCompatibility` of the Go client, which got them from the Java client.
    #[tokio::test]
    #[cfg(all(
        feature = "flate2",
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn a_zlib_message_without_an_end_marker_is_decompressed() {
        const FROM_JAVA: &[u8] = b"\x78\x9c\xca\x48\xcd\xc9\xc9\x07\x00\x00\x00\xff\xff";
        const COMPLETE: &[u8] = b"\x78\x9c\xcb\x48\xcd\xc9\xc9\x07\x00\x06\x2c\x02\x15";
        for (case, data, uncompressed_size, expected) in [
            ("from Java", FROM_JAVA, 5, Some("hello")),
            ("cut off", FROM_JAVA, 6, None),
            (
                "complete, but the size is wrong",
                COMPLETE,
                3,
                Some("hello"),
            ),
        ] {
            let zlib = proto::CompressionType::Zlib;
            match (
                receive_compressed(zlib, data, uncompressed_size).await,
                expected,
            ) {
                (Ok(text), Some(expected)) => assert_eq!(text, expected, "{case}"),
                (Err(error), None) => {
                    assert!(error.starts_with("consumer error"), "{case}: {error}")
                }
                (msg, _) => panic!("{case}: {msg:?}"),
            }
        }
    }

    /// All other clients write a raw block. The bytes from Java are from `TestJavaCompatibility`
    /// of the Go client. Topics can still have the framed format of older versions of this client.
    #[tokio::test]
    #[cfg(all(
        feature = "snap",
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn both_snappy_formats_are_decompressed() {
        const FROM_JAVA: &[u8] = b"\x05\x10hello";
        const FRAMED: &[u8] = b"\xff\x06\x00\x00sNaPpY\x01\x09\x00\x00\xbb\x1f\x1c\x19hello";
        for (case, data, uncompressed_size, expected) in [
            ("from Java", FROM_JAVA, 5, Some("hello")),
            ("framed", FRAMED, 5, Some("hello")),
            ("empty", b"\x00", 0, Some("")),
            ("framed and empty", b"", 0, Some("")),
            ("another size than the message", FROM_JAVA, 4, None),
        ] {
            let snappy = proto::CompressionType::Snappy;
            match (
                receive_compressed(snappy, data, uncompressed_size).await,
                expected,
            ) {
                (Ok(text), Some(expected)) => assert_eq!(text, expected, "{case}"),
                (Err(error), None) => {
                    assert!(
                        error.contains("a Snappy block of 5 bytes"),
                        "{case}: {error}"
                    )
                }
                (msg, _) => panic!("{case}: {msg:?}"),
            }
        }
    }

    /// The other clients ack such a message with `ChecksumMismatch` and go on. Ending the
    /// connection stops everything else on it, and the broker sends the same message again. The
    /// application gets only the next message.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_message_with_a_wrong_checksum_does_not_end_the_connection() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|_, command| {
            let Some(flow) = &command.flow else {
                return Answer::Usual;
            };
            let message = |entry_id| entry_on_the_wire(flow.consumer_id, entry_id, None);
            let mut damaged = message(1);
            *damaged.last_mut().unwrap() ^= 1;
            Answer::Bytes([damaged, message(2)].concat())
        })
        .await;
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .build()
            .await
            .unwrap();
        let mut consumer = consumer_with(&client, "topic", "sub", SubType::Shared).await;

        let next = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        assert_eq!(next.unwrap().deserialize().unwrap().msg, 2);
        assert_eq!(broker.commands(|c| c.connect.clone()).len(), 1);
        let acks = || {
            broker.commands(|c| {
                let ack = c.ack.clone()?;
                Some((ack.message_id[0].entry_id, ack.validation_error))
            })
        };
        let deadline = Instant::now() + DEFAULT_RECV_TIMEOUT;
        while acks().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mismatch = proto::command_ack::ValidationError::ChecksumMismatch as i32;
        assert_eq!(acks(), [(0, (1, Some(mismatch)))]);
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn message_command(consumer_id: u64, entry_id: u64) -> proto::BaseCommand {
        proto::BaseCommand {
            r#type: proto::base_command::Type::Message as i32,
            message: Some(proto::CommandMessage {
                consumer_id,
                message_id: MessageIdData {
                    ledger_id: 1,
                    entry_id,
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// The bytes of a message for a consumer. The data is the number of its entry, once for each
    /// message of a batch.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn entry_on_the_wire(consumer_id: u64, entry_id: u64, batch_size: Option<i32>) -> Vec<u8> {
        let number = serde_json::to_vec(&test_data("topic", entry_id as u32)).unwrap();
        crate::test_utils::encode(crate::message::Message {
            command: message_command(consumer_id, entry_id),
            payload: Some(Ok(Payload {
                metadata: proto::MessageMetadata {
                    num_messages_in_batch: batch_size,
                    ..Default::default()
                },
                data: number.repeat(batch_size.unwrap_or(1) as usize),
            })),
        })
    }

    /// The broker counts each message of a batch. If the consumer does not ask for all of them
    /// again, each damaged batch makes its window smaller, until it gets nothing more.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn damaged_messages_give_their_permits_back() {
        use crate::test_utils::{Answer, FakeBroker};

        // 6 of the 10 permits, so the consumer asks for more
        for (entries, batch_size) in [(6, None), (2, Some(3)), (1, Some(6))] {
            let broker = FakeBroker::start(move |_, command| match &command.flow {
                Some(flow) if flow.message_permits == 10 => {
                    let damaged = (0..entries).map(|entry_id| {
                        let mut bytes = entry_on_the_wire(flow.consumer_id, entry_id, batch_size);
                        *bytes.last_mut().unwrap() ^= 1;
                        bytes
                    });
                    Answer::Bytes(damaged.collect::<Vec<_>>().concat())
                }
                _ => Answer::Usual,
            })
            .await;
            let builder = Pulsar::builder(&broker.url, TokioExecutor);
            let client: Pulsar<_> = builder.build().await.unwrap();
            let _consumer = batch_consumer(&client, "topic", SubType::Shared)
                .with_batch_size(10)
                .build::<TestData>()
                .await
                .unwrap();

            let flows = || broker.commands(|c| Some(c.flow.as_ref()?.message_permits));
            let deadline = Instant::now() + DEFAULT_RECV_TIMEOUT;
            while flows().len() < 2 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let case = format!("{entries} entries with a batch size of {batch_size:?}");
            assert_eq!(flows(), [(0, 10), (0, 6)], "{case}");
            // one for the whole entry
            let acks = broker.commands(|c| {
                let ack = c.ack.as_ref()?;
                let [id] = &ack.message_id[..] else {
                    panic!("{ack:?}");
                };
                Some((id.entry_id, id.batch_index, ack.validation_error))
            });
            let mismatch = proto::command_ack::ValidationError::ChecksumMismatch as i32;
            let expected = (0..entries).map(|entry_id| (0, (entry_id, None, Some(mismatch))));
            assert_eq!(acks, expected.collect::<Vec<_>>(), "{case}");
        }
    }

    /// The damage is in the size of the metadata, so the client cannot tell how many permits the
    /// batch used. If the batch is larger than what was left of the window, the broker sends nothing
    /// until it gets enough new ones.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_damaged_batch_of_unknown_size_does_not_stop_the_consumer() {
        use crate::test_utils::{Answer, FakeBroker};

        /// What the broker does when the consumer asks for its permits
        #[derive(Clone, Copy, Debug)]
        enum Stats {
            Permits,
            Error,
            CloseConnection,
        }
        let case = |topic: &'static str, durable, batch_size: i32, stats, flows: [u32; 2]| async move {
            const DAMAGED: u64 = 6;
            // the permits and the next entry
            let state = std::sync::Mutex::new((0, 1));
            let broker = FakeBroker::start(move |_, command| {
                let (permits, entry_id) = &mut *state.lock().unwrap();
                if let Some(request) = &command.consumer_stats {
                    let mut answer = proto::CommandConsumerStatsResponse {
                        request_id: request.request_id,
                        ..Default::default()
                    };
                    match stats {
                        Stats::Permits => {
                            answer.available_permits = Some(i64::from(*permits) as u64);
                        }
                        Stats::Error => {
                            answer.error_code = Some(proto::ServerError::UnknownError as i32);
                        }
                        Stats::CloseConnection => return Answer::CloseConnection,
                    }
                    let command = proto::BaseCommand {
                        r#type: proto::base_command::Type::ConsumerStatsResponse as i32,
                        consumer_stats_response: Some(answer),
                        ..Default::default()
                    };
                    return Answer::Bytes(crate::test_utils::encode(crate::message::Message {
                        command,
                        payload: None,
                    }));
                }
                if command.subscribe.is_some() {
                    // a new subscription starts without permits
                    *permits = 0;
                }
                let Some(flow) = &command.flow else {
                    return Answer::Usual;
                };
                *permits += flow.message_permits as i32;
                let mut answer = Vec::new();
                while *permits > 0 {
                    let batch_size = (*entry_id == DAMAGED).then_some(batch_size);
                    let mut bytes = entry_on_the_wire(flow.consumer_id, *entry_id, batch_size);
                    if batch_size.is_some() {
                        // 4 bytes for the total size, 4 for the size of the command, and the
                        // command. Then 2 for the magic number, 4 for the checksum and 4 for the
                        // size of the metadata.
                        let command_size = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
                        bytes[8 + command_size as usize + 6] ^= 1;
                    }
                    answer.extend(bytes);
                    *permits -= batch_size.unwrap_or(1);
                    *entry_id += 1;
                }
                Answer::Bytes(answer)
            })
            .await;
            let builder = Pulsar::builder(&broker.url, TokioExecutor);
            let client: Pulsar<_> = builder.build().await.unwrap();
            let mut consumer = batch_consumer(&client, topic, SubType::Exclusive)
                .with_options(ConsumerOptions::default().durable(durable))
                .with_batch_size(10)
                .build::<TestData>()
                .await
                .unwrap();

            let case = format!("{topic}, durable: {durable}, batch of {batch_size}, {stats:?}");
            let mut last = 0;
            // more than one window after the batch
            while last < 20 {
                let next = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
                let next = next.unwrap_or_else(|_| panic!("{case}: nothing after {last}"));
                last = next.deserialize().unwrap().msg;
            }
            let acks = broker.commands(|c| Some(c.ack.as_ref()?.message_id[0].entry_id));
            assert_eq!(acks, [(0, DAMAGED)], "{case}");
            let subscribed = broker.commands(|c| c.subscribe.clone()).len();
            let asked = broker.commands(|c| c.consumer_stats).len();
            let counts = match stats {
                // the broker sends it everything again that is not acked
                Stats::Error if durable => (2, 1),
                Stats::Permits | Stats::Error => (1, 1),
                Stats::CloseConnection => (2, 1),
            };
            assert_eq!((subscribed, asked), counts, "{case}");
            let permits = broker.commands(|c| Some(c.flow.as_ref()?.message_permits));
            let permits = permits.into_iter().map(|(_, permits)| permits).take(2);
            assert_eq!(permits.collect::<Vec<_>>(), flows, "{case}");
        };
        let non_persistent = "non-persistent://public/default/topic";
        futures::join!(
            // the broker has 10 - 5 - 30 permits
            case("topic", true, 30, Stats::Permits, [10, 35]),
            case("topic", false, 30, Stats::Permits, [10, 35]),
            case(non_persistent, true, 30, Stats::Permits, [10, 35]),
            // the broker has no permits, and three messages wait in the client
            case("topic", false, 2, Stats::Permits, [10, 7]),
            // A full window for the new subscription. A reader would start at its first position
            // again, and maybe get the same batch: 5 for the messages, 1 and 10 for the batch.
            case("topic", true, 10, Stats::Error, [10, 10]),
            case("topic", false, 10, Stats::Error, [10, 16]),
            case("topic", false, 30, Stats::CloseConnection, [10, 10]),
        );
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_reader_goes_on_after_a_message_with_a_wrong_checksum() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|_, command| {
            let Some(flow) = &command.flow else {
                return Answer::Usual;
            };
            let entry = |entry_id| entry_on_the_wire(flow.consumer_id, entry_id, None);
            let mut damaged = entry(2);
            *damaged.last_mut().unwrap() ^= 1;
            Answer::Bytes([entry(1), damaged, entry(3)].concat())
        })
        .await;
        let builder = Pulsar::builder(&broker.url, TokioExecutor);
        let client: Pulsar<_> = builder.build().await.unwrap();
        let mut reader = client
            .reader()
            .with_topic("topic")
            .into_reader::<TestData>()
            .await
            .unwrap();

        for expected in [1, 3] {
            let next = tokio::time::timeout(DEFAULT_RECV_TIMEOUT, reader.next()).await;
            let next = next.unwrap_or_else(|_| panic!("no message {expected}"));
            let msg = next.expect("the reader stopped").unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
        }
        assert_eq!(broker.commands(|c| c.connect.clone()).len(), 1);
        let mismatch = proto::command_ack::ValidationError::ChecksumMismatch as i32;
        let acks = || {
            broker.commands(|c| {
                let ack = c.ack.as_ref()?;
                Some((ack.message_id[0].entry_id, ack.validation_error))
            })
        };
        let deadline = Instant::now() + DEFAULT_RECV_TIMEOUT;
        while acks().len() < 3 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut acks = acks();
        // the application acks at the same time as the client
        acks.sort();
        assert_eq!(
            acks,
            [(0, (1, None)), (0, (2, Some(mismatch))), (0, (3, None))]
        );
    }

    /// Producers in other languages can send any bytes as a key or a property. The checksum is
    /// right, so the application must get the message, and the ones after it.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_key_or_a_property_that_is_not_utf8_does_not_stop_the_consumer() {
        use crate::{
            message::{proto::SingleMessageMetadata, BatchedMessage},
            test_utils::{Answer, FakeBroker},
        };

        // whether the message is in a batch, its key and the value of its property
        const MESSAGES: [(bool, &str, &str); 5] = [
            (false, "TEXT", "value"),
            (false, "key", "TEXT"),
            (true, "TEXT", "value"),
            (true, "key", "TEXT"),
            (false, "key", "value"),
        ];
        let entry = |consumer_id, entry_id: usize| {
            let (in_batch, key, value) = MESSAGES[entry_id];
            let mut metadata = proto::MessageMetadata {
                partition_key: Some(key.to_string()),
                properties: vec![proto::KeyValue {
                    key: "property".to_string(),
                    value: value.to_string(),
                }],
                ..Default::default()
            };
            let mut data = b"data".to_vec();
            if in_batch {
                let message = BatchedMessage {
                    metadata: SingleMessageMetadata {
                        partition_key: metadata.partition_key.take(),
                        properties: std::mem::take(&mut metadata.properties),
                        payload_size: data.len() as i32,
                        ..Default::default()
                    },
                    payload: std::mem::take(&mut data),
                };
                message.serialize(&mut data);
                metadata.num_messages_in_batch = Some(1);
            }
            crate::test_utils::encode_with_invalid_texts(crate::message::Message {
                command: message_command(consumer_id, entry_id as u64),
                payload: Some(Ok(Payload { metadata, data })),
            })
        };
        let broker = FakeBroker::start(move |_, command| match &command.flow {
            Some(flow) => {
                let entries = (0..MESSAGES.len()).map(|entry_id| entry(flow.consumer_id, entry_id));
                Answer::Bytes(entries.collect::<Vec<_>>().concat())
            }
            None => Answer::Usual,
        })
        .await;
        let builder = Pulsar::builder(&broker.url, TokioExecutor);
        let client: Pulsar<_> = builder.build().await.unwrap();
        let mut consumer: Consumer<String, _> = batch_consumer(&client, "topic", SubType::Shared)
            .build()
            .await
            .unwrap();

        for case in MESSAGES {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
            let msg = msg.unwrap_or_else(|e| panic!("{case:?}: {e}"));
            let (_, key, value) = case;
            let received = |text: &str| text.replace("TEXT", "T\u{fffd}XT");
            assert_eq!(msg.key(), Some(received(key)), "{case:?}");
            let properties = &msg.metadata().properties;
            assert_eq!(properties[0].value, received(value), "{case:?}");
            assert_eq!(msg.deserialize().unwrap(), "data", "{case:?}");
        }
        assert_eq!(broker.commands(|c| c.connect.clone()).len(), 1);
    }

    /// A compacted topic with a batch of which messages 1, 2 and 3 are left, and a batch with
    /// messages 5 and 6.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn compacted_topic(client: &Pulsar<TokioExecutor>) -> String {
        let topic = format!("batch_compacted_{}", rand::random::<u32>());
        let mut msg = 0;
        for keys in [&["a", "b", "a", "c", "d"][..], &["d", "e"]] {
            let mut producer = client
                .producer()
                .with_topic(&topic)
                .with_options(crate::ProducerOptions {
                    batch_size: Some(keys.len() as u32),
                    ..Default::default()
                })
                .build()
                .await
                .unwrap();
            let mut receipts = Vec::new();
            for key in keys {
                let message = producer::Message {
                    payload: serde_json::to_vec(&test_data(&topic, msg)).unwrap(),
                    partition_key: Some(key.to_string()),
                    ..Default::default()
                };
                receipts.push(producer.send_non_blocking(message).await.unwrap());
                msg += 1;
            }
            try_join_all(receipts).await.unwrap();
        }
        crate::test_utils::compact_topic(&topic).await;
        topic
    }

    /// The broker keeps an empty message for each message that it removed from a batch.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn messages_that_compaction_removed_are_skipped() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = compacted_topic(&client).await;
        let mut consumer = batch_consumer(&client, &topic, SubType::Exclusive)
            .with_options(
                ConsumerOptions::default()
                    .with_initial_position(InitialPosition::Earliest)
                    .read_compacted(true),
            )
            .build()
            .await
            .unwrap();
        let (numbers, messages) = recv_exactly(&mut consumer, 5).await;
        assert_eq!(numbers, [1, 2, 3, 5, 6]);
        let places = messages[..3].iter().map(|msg| {
            let id = msg.message_id();
            (id.batch_index.unwrap(), id.batch_size.unwrap())
        });
        assert_eq!(Vec::from_iter(places), [(1, 5), (2, 5), (3, 5)]);

        consumer.ack(&messages[0]).await.unwrap();
        consumer.ack(&messages[2]).await.unwrap();
        consumer.nack(&messages[1]).await.unwrap();
        // the broker sends everything again that comes after the nacked message
        let (numbers, messages) = recv_exactly(&mut consumer, 3).await;
        assert_eq!(numbers, [2, 5, 6]);
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 2).await;
        for msg in &messages {
            consumer.ack(msg).await.unwrap();
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    /// The broker counts them against the permits, so a consumer that does not return them stops.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn messages_that_compaction_removed_give_their_permits_back() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("batch_compacted_permits_{}", rand::random::<u32>());
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(crate::ProducerOptions {
                batch_size: Some(10),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        // compaction leaves the last message of each batch, and the last one with the key "0"
        for batch in 0..30 {
            let mut receipts = Vec::new();
            for index in 0..10 {
                let msg = batch * 10 + index;
                let key = if index == 9 { msg } else { 0 };
                let message = producer::Message {
                    payload: serde_json::to_vec(&test_data(&topic, msg)).unwrap(),
                    partition_key: Some(key.to_string()),
                    ..Default::default()
                };
                receipts.push(producer.send_non_blocking(message).await.unwrap());
            }
            try_join_all(receipts).await.unwrap();
        }
        crate::test_utils::compact_topic(&topic).await;

        let mut consumer = batch_consumer(&client, &topic, SubType::Exclusive)
            .with_batch_size(10)
            .with_options(
                ConsumerOptions::default()
                    .with_initial_position(InitialPosition::Earliest)
                    .read_compacted(true),
            )
            .build()
            .await
            .unwrap();
        let (numbers, _) = recv_exactly(&mut consumer, 31).await;
        let mut left = Vec::from_iter((0..30).map(|batch| batch * 10 + 9));
        left.insert(29, 298);
        assert_eq!(numbers, left);
    }

    /// The last message of the batch is one that the application does not get.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn cumulative_ack_covers_the_messages_that_compaction_removed() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = compacted_topic(&client).await;
        let mut consumer = batch_consumer(&client, &topic, SubType::Exclusive)
            .with_options(
                ConsumerOptions::default()
                    .with_initial_position(InitialPosition::Earliest)
                    .read_compacted(true),
            )
            .build()
            .await
            .unwrap();
        let (numbers, messages) = recv_exactly(&mut consumer, 5).await;
        assert_eq!(numbers, [1, 2, 3, 5, 6]);

        consumer.cumulative_ack(&messages[1]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 2).await;
        consumer.cumulative_ack(&messages[2]).await.unwrap();
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 1).await;
    }

    /// All messages of a non-persistent topic have the same id.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_on_a_non_persistent_topic_do_not_affect_the_next_batch() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!(
            "non-persistent://public/default/batch_{}",
            rand::random::<u32>()
        );
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, None).await;
        send_batch(&client, &topic, 0..3).await;
        let (_, messages) = recv_exactly(&mut consumer, 3).await;
        consumer.ack(&messages[0]).await.unwrap();

        send_batch(&client, &topic, 3..6).await;
        assert_eq!(recv_exactly(&mut consumer, 3).await.0, [3, 4, 5]);
    }

    /// Receives and acks a backlog of `count` messages until nothing more comes. Returns how many
    /// messages came more than once.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn duplicates_in_backlog(
        consumer: &mut Consumer<TestData, TokioExecutor>,
        topic: &str,
        count: usize,
    ) -> usize {
        let mut seen = std::collections::HashSet::new();
        let mut received = 0;
        loop {
            // copies come right after the last message, a reconnection can take longer
            let wait = if seen.len() < count { 20 } else { 2 };
            let Ok(msg) = recv_within(consumer, Duration::from_secs(wait)).await else {
                break;
            };
            // slower than the broker, so that the receive queue stays full
            tokio::time::sleep(Duration::from_millis(1)).await;
            consumer.ack(&msg).await.unwrap();
            seen.insert(msg.deserialize().unwrap().msg);
            received += 1;
        }
        // the first message was received before
        assert!(seen.len() >= count - 1, "only {} messages", seen.len());
        wait_for_stat(topic, |s| s["msgBacklog"].as_u64(), 0).await;
        received - seen.len()
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_wait_for_the_new_subscription_after_the_broker_closed_the_consumer() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "full_queue_unload", 500, None).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 10, None).await;
        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        crate::test_utils::unload_topic("public", "default", &topic).await;
        // the unload can return before the close is here, and acks sent in between are lost
        let consumers = |s: &serde_json::Value| Some(s["consumers"].as_array()?.len() as u64);
        wait_for_stat(&topic, consumers, 1).await;

        let duplicates = duplicates_in_backlog(&mut consumer, &topic, 500).await;
        assert_eq!(duplicates, 0);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn reconnections_do_not_pile_up_messages_for_a_paused_application() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "full_queue_reconnect", 300, None).await;
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 10, None).await;
        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let address = client.lookup_topic(&topic).await.unwrap();
            let connection = client.manager.get_connection(&address).await.unwrap();
            connection.sender().simulate_writer_failure();
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let duplicates = duplicates_in_backlog(&mut consumer, &topic, 300).await;
        assert!(duplicates <= 12, "{duplicates} duplicates");
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    /// Makes the dead letter topic refuse `large`, and returns the URL of the limit.
    pub(super) async fn refuse_large_messages(
        client: &Pulsar<TokioExecutor>,
        dead_letter_topic: &str,
        large: &TestData,
    ) -> String {
        let limit = format!(
            "http://127.0.0.1:8080/admin/v2/persistent/public/default/{dead_letter_topic}/maxMessageSize"
        );
        let admin = reqwest::Client::new();
        let mut attempts = 0;
        while client
            .send(dead_letter_topic, large)
            .await
            .unwrap()
            .await
            .is_ok()
        {
            attempts += 1;
            assert!(attempts < 60, "the broker does not apply the limit");
            let _ = admin.post(&limit).json(&1000).send().await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        limit
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    /// Sends `messages` as one batch and nacks it, so that they are due for `<topic>_dlq`.
    async fn nack_batch_to_dead_letters(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        messages: &[TestData],
        compression: Option<crate::compression::Compression>,
        nack_delay: Duration,
    ) -> Consumer<TestData, TokioExecutor> {
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(topic)
            .with_subscription("sub")
            .with_subscription_type(SubType::Shared)
            .with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: 1,
                dead_letter_topic: format!("{topic}_dlq"),
            })
            .with_nack_redelivery_delay(nack_delay)
            .build()
            .await
            .unwrap();
        let mut producer = client
            .producer()
            .with_topic(topic)
            .with_options(crate::ProducerOptions {
                batch_size: Some(messages.len() as u32),
                compression,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        for message in messages {
            let _receipt = producer.send_non_blocking(message).await.unwrap();
        }
        let mut received = Vec::new();
        for _ in messages {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
            received.push(msg.unwrap());
        }
        // one nack brings the whole batch back, and without a delay each other one can do it again
        consumer.nack(&received[0]).await.unwrap();
        consumer
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn batch_is_acked_once_all_of_it_is_in_the_dead_letter_topic() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("dead_letter_batch_{}", rand::random::<u32>());
        let dead_letter_topic = format!("{topic}_dlq");
        let messages = [
            test_data(&topic, 0),
            test_data(&"x".repeat(5000), 1),
            test_data(&topic, 2),
        ];

        let limit = refuse_large_messages(&client, &dead_letter_topic, &messages[1]).await;
        let mut dead_letters: Consumer<TestData, _> = client
            .consumer()
            .with_topic(&dead_letter_topic)
            .with_subscription("dead_letters")
            .build()
            .await
            .unwrap();
        let mut consumer = nack_batch_to_dead_letters(
            &client,
            &topic,
            &messages,
            None,
            Duration::from_millis(500),
        )
        .await;

        let error = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        assert!(error.is_err_and(|e| e.starts_with("consumer error")));

        // the batch is still in the topic, and the next attempt succeeds
        let response = reqwest::Client::new().delete(&limit).send().await.unwrap();
        assert!(response.status().is_success());
        let mut received = std::collections::HashSet::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        while received.len() < messages.len() {
            let msg = recv_within(&mut dead_letters, deadline - Instant::now())
                .await
                .unwrap_or_else(|e| panic!("only {received:?}: {e}"));
            received.insert(msg.deserialize().unwrap().msg);
        }
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn refused_dead_letter_does_not_stop_the_others() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("dead_letter_refused_message_{}", rand::random::<u32>());
        let large = test_data(&"x".repeat(5000), 1);
        refuse_large_messages(&client, &format!("{topic}_dlq"), &large).await;
        assert_only_this_dead_letter_is_refused(&client, &topic, large, None).await;
    }

    #[tokio::test]
    #[cfg(all(
        feature = "lz4",
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn dead_letter_above_the_limit_of_the_broker_does_not_stop_the_others() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("dead_letter_too_large_{}", rand::random::<u32>());
        // it is small enough for the original topic, but dead letters are not compressed
        let large = test_data(&"x".repeat(6_000_000), 1);
        let compression = Some(crate::compression::Compression::Lz4(Default::default()));
        assert_only_this_dead_letter_is_refused(&client, &topic, large, compression).await;
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    /// Sends `large` between small messages, and all of them must get to `<topic>_dlq` but this one.
    async fn assert_only_this_dead_letter_is_refused(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        large: TestData,
        compression: Option<crate::compression::Compression>,
    ) {
        let dead_letter_topic = format!("{topic}_dlq");
        let messages = [test_data(topic, 0), large, test_data(topic, 2)];
        let mut dead_letters: Consumer<TestData, _> = client
            .consumer()
            .with_topic(&dead_letter_topic)
            .with_subscription("dead_letters")
            .build()
            .await
            .unwrap();

        // without a nack delay, only the delay after a failure limits the attempts
        let mut consumer =
            nack_batch_to_dead_letters(client, topic, &messages, compression, Duration::ZERO).await;
        for msg in 3..6 {
            let receipt = client.send(topic, &test_data(topic, msg)).await.unwrap();
            receipt.await.unwrap();
        }

        let end = tokio::time::sleep(Duration::from_secs(4));
        futures::pin_mut!(end);
        let mut failures = 0;
        let mut moved = Vec::new();
        loop {
            tokio::select! {
                received = consumer.next() => match received.unwrap() {
                    Ok(msg) => consumer.nack(&msg).await.unwrap(),
                    Err(_) => failures += 1,
                },
                msg = dead_letters.next() => {
                    moved.push(msg.unwrap().unwrap().deserialize().unwrap().msg);
                }
                _ = &mut end => break,
            }
        }
        // also those of the same batch, and each of these only once
        moved.sort_unstable();
        // Pulsar 2.11.4 can send the entries of the other messages twice after one nack
        moved.dedup_by(|a, b| a == b && *a > 2);
        assert_eq!(moved, [0, 2, 3, 4, 5], "moved");
        // after 0, 1 and 3 seconds
        assert!((2..=3).contains(&failures), "{failures} attempts");
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn reader_keeps_the_messages_it_holds_when_it_reconnects() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("reader_reconnect_{}", rand::random::<u32>());
        // the default position is the end of the topic
        let mut reader = client
            .reader()
            .with_topic(&topic)
            .with_subscription("sub")
            .with_options(ConsumerOptions::default().with_receiver_queue_size(5))
            .into_reader::<TestData>()
            .await
            .unwrap();
        let mut producer = client.producer().with_topic(&topic).build().await.unwrap();
        for msg in 0..50 {
            let message = test_data(&topic, msg);
            let receipt = producer.send_non_blocking(&message).await.unwrap();
            receipt.await.unwrap();
        }
        // the broker sent everything: the client holds what does not fit in the receive queue
        wait_for_stat(&topic, |s| s["msgOutCounter"].as_u64(), 50).await;
        crate::test_utils::unload_topic("public", "default", &topic).await;

        for expected in 0..50 {
            let msg = timeout(Duration::from_secs(10), reader.next())
                .await
                .unwrap_or_else(|_| panic!("message {expected} never arrives"))
                .unwrap()
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn paused_application_gets_no_more_messages_from_the_broker() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "paused_flow", 50, Some(50)).await;
        // the batch uses all permits, and most of it waits for the receive queue
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(&topic)
            .with_subscription("sub")
            .with_subscription_type(SubType::Exclusive)
            .with_batch_size(10)
            .with_options(
                ConsumerOptions::default()
                    .with_receiver_queue_size(5)
                    .with_initial_position(InitialPosition::Earliest),
            )
            .build()
            .await
            .unwrap();
        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        let mut producer = client.producer().with_topic(&topic).build().await.unwrap();
        let message = test_data(&topic, 50);
        let receipt = producer.send_non_blocking(&message).await.unwrap();
        receipt.await.unwrap();

        tokio::time::sleep(Duration::from_millis(1500)).await;
        let stats = crate::test_utils::subscription_stats(&topic, "sub").await;
        assert_eq!(stats["msgOutCounter"], 50);

        for expected in 1..=50 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn time_in_the_receive_queue_does_not_count_as_resend_delay() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "resend_queue_time", 20, None).await;
        let delay = Some(Duration::from_secs(1));
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, delay).await;
        // the application is busy for longer than the delay, and acks at once afterwards
        tokio::time::sleep(Duration::from_secs(3)).await;
        for expected in 0..20 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, expected);
            consumer.ack(&msg).await.unwrap();
        }
        assert!(
            recv_within(&mut consumer, Duration::from_secs(2))
                .await
                .is_err(),
            "a message was sent again although it was acked at once"
        );
    }

    #[tokio::test]
    async fn dropped_creation_does_not_leave_a_consumer_on_the_broker() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("consumer_dropped_creation_{}", rand::random::<u32>());
        let consumer = || {
            client
                .consumer()
                .with_topic(&topic)
                .with_subscription("sub")
                .build::<TestData>()
        };
        let _kept = consumer().await.unwrap();

        crate::test_utils::drop_at_each_step(|| async {
            consumer().await.unwrap();
        })
        .await;

        let consumers = |s: &serde_json::Value| Some(s["consumers"].as_array()?.len() as u64);
        wait_for_stat(&topic, consumers, 1).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn failed_dead_letter_does_not_stop_a_topic_of_a_multi_topic_consumer() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("multi_topic_dead_letter_{}", rand::random::<u32>());
        let other_topic = format!("{topic}_other");
        let dead_letter_topic = format!("{topic}_dlq");
        let large = test_data(&"x".repeat(5000), 0);
        refuse_large_messages(&client, &dead_letter_topic, &large).await;
        let send = |topic: String, msg: TestData| {
            let client = client.clone();
            async move { client.send(topic, &msg).await.unwrap().await.unwrap() }
        };
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topics([&topic, &other_topic])
            .with_subscription("sub")
            .with_subscription_type(SubType::Shared)
            .with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: 1,
                dead_letter_topic,
            })
            .with_nack_redelivery_delay(Duration::ZERO)
            .build()
            .await
            .unwrap();

        send(topic.clone(), test_data(&topic, 1)).await;
        let received_before = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        send(topic.clone(), large).await;
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        consumer.nack(&msg).await.unwrap();

        // the dead letter fails after 0, 1 and 3 seconds
        for i in 2..22 {
            let topic = if i % 2 == 0 { &topic } else { &other_topic };
            send(topic.clone(), test_data(topic, i)).await;
            let sent_at = Instant::now();
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(msg.deserialize().unwrap().msg, i);
            // the end of the timeout also polls the consumer: a missed wake shows only as a delay
            let delay = sent_at.elapsed();
            assert!(delay < DEFAULT_RECV_TIMEOUT / 2, "received after {delay:?}");
            consumer.ack(&msg).await.unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        consumer.ack(&received_before).await.unwrap();
        // only the refused message is left
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 1).await;
    }

    /// An error leaves the consumer of a topic in place, so only the end of its stream tells that it
    /// stopped for good.
    #[tokio::test]
    #[cfg(feature = "admin-api")]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn stopped_topic_of_a_multi_topic_consumer_comes_back() {
        let admin = "http://127.0.0.1:8080/admin/v2";
        let namespace = format!("public/no_autocreate_{}", rand::random::<u32>());
        let topic = format!("persistent://{namespace}/stopped");
        let other_topic = format!("persistent://{namespace}/other");
        let http = reqwest::Client::new();
        let ok = |res: Result<reqwest::Response, reqwest::Error>| {
            let res = res.unwrap();
            assert!(res.status().is_success(), "admin call failed: {res:?}");
        };
        let stopped_url = format!("{admin}/persistent/{namespace}/stopped");
        ok(http
            .put(format!("{admin}/namespaces/{namespace}"))
            .send()
            .await);
        ok(http
            .post(format!("{admin}/namespaces/{namespace}/autoTopicCreation"))
            .json(&serde_json::json!({"allowAutoTopicCreation": false}))
            .send()
            .await);
        ok(http.put(&stopped_url).send().await);
        ok(http
            .put(format!("{admin}/persistent/{namespace}/other"))
            .send()
            .await);

        let client = crate::test_utils::new_pulsar().await;
        let send = |topic: &str, msg: u32| {
            let (client, topic) = (client.clone(), topic.to_string());
            async move {
                let message = test_data(&topic, msg);
                client.send(topic, &message).await.unwrap().await.unwrap()
            }
        };
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topics([&topic, &other_topic])
            .with_subscription("sub")
            .with_options(
                ConsumerOptions::default().with_initial_position(InitialPosition::Earliest),
            )
            .with_topic_refresh(Duration::from_secs(1))
            .build()
            .await
            .unwrap();

        // the consumer of the topic cannot reconnect, and stops
        ok(http
            .delete(format!("{stopped_url}?force=true"))
            .send()
            .await);
        let deleted_at = Instant::now();
        while consumer
            .ack_with_id(&topic, MessageIdData::default())
            .await
            .is_ok()
        {
            assert!(deleted_at.elapsed() < RECOVERY_TIMEOUT, "still connected");
            let _ = recv_within(&mut consumer, Duration::from_millis(100)).await;
        }
        send(&other_topic, 1).await;
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(msg.deserialize().unwrap().msg, 1);

        ok(http.put(&stopped_url).send().await);
        send(&topic, 2).await;
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .expect("the topic is not read again");
        assert_eq!(msg.deserialize().unwrap().msg, 2);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letter_topic_that_refuses_producers_does_not_stop_the_consumer() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let client_with = |max_retries, operation_timeout| {
            Pulsar::builder("pulsar://127.0.0.1:6650", TokioExecutor)
                .with_operation_retry_options(crate::OperationRetryOptions {
                    operation_timeout,
                    retry_delay: Duration::from_millis(500),
                    max_retries,
                })
                .build()
        };
        let topic = format!("dead_letter_refused_{}", rand::random::<u32>());
        let dead_letter_topic = format!("{topic}_dlq");

        // the only producer that the dead letter topic accepts, once the broker applies the limit
        let once = client_with(Some(0), Duration::from_secs(30)).await.unwrap();
        let mut dead_letters: Consumer<TestData, _> = once
            .consumer()
            .with_topic(&dead_letter_topic)
            .with_subscription("dead_letters")
            .build()
            .await
            .unwrap();
        let only_producer = once
            .producer()
            .with_topic(&dead_letter_topic)
            .build()
            .await
            .unwrap();
        let limit = format!(
            "http://127.0.0.1:8080/admin/v2/persistent/public/default/{dead_letter_topic}/maxProducers"
        );
        let admin = reqwest::Client::new();
        let mut attempts = 0;
        while once
            .producer()
            .with_topic(&dead_letter_topic)
            .build()
            .await
            .is_ok()
        {
            attempts += 1;
            assert!(attempts < 60, "the broker does not apply the limit");
            let _ = admin.post(&limit).json(&1).send().await;
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // without a limit of retries, as by default
        let client = client_with(None, Duration::from_secs(2)).await.unwrap();
        let mut consumer = nack_batch_to_dead_letters(
            &client,
            &topic,
            &[test_data(&topic, 0)],
            None,
            Duration::from_millis(500),
        )
        .await;
        let error = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        assert!(
            error
                .as_ref()
                .is_err_and(|e| e.starts_with("consumer error")),
            "{:?}",
            error.err()
        );

        // the consumer and the client still work
        client
            .send(&topic, &test_data(&topic, 1))
            .await
            .unwrap()
            .await
            .unwrap();
        loop {
            match recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await {
                Ok(msg) => {
                    assert_eq!(msg.deserialize().unwrap().msg, 1);
                    consumer.ack(&msg).await.unwrap();
                    break;
                }
                // the next attempts
                Err(e) => assert!(e.starts_with("consumer error"), "{e}"),
            }
        }

        // the message is still in the topic, and moves once the dead letter topic accepts it
        drop(only_producer);
        let msg = recv_within(&mut dead_letters, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(msg.deserialize().unwrap().msg, 0);
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letter_queue() {
        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";

        let test_id: u16 = rand::random();
        let topic = format!("dead_letter_queue_test_{test_id}");
        let test_msg: u32 = rand::random();

        let message_data = TestData {
            topic: topic.clone(),
            msg: test_msg,
        };
        let message_metadata = TestMessageMetadata {
            properties: HashMap::from([
                ("k_1".to_string(), "v_1".to_string()),
                ("k_2".to_string(), "v_2".to_string()),
            ]),
            partition_key: Some("partition_key".to_string()),
            ordering_key: Some(b"ordering_key".to_vec()),
            event_time: Some(rand::random()),
        };

        let mut message = <&TestData>::serialize_message(&message_data).unwrap();
        message.properties = message_metadata.properties.clone();
        message.partition_key = message_metadata.partition_key.clone();
        message.ordering_key = message_metadata.ordering_key.clone();
        message.event_time = message_metadata.event_time;

        let dead_letter_topic = format!("{topic}_dlq");

        let dead_letter_policy = DeadLetterPolicy {
            max_redeliver_count: 1,
            dead_letter_topic: dead_letter_topic.clone(),
        };

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        println!("creating consumer");
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(topic.clone())
            .with_subscription("nack")
            .with_subscription_type(SubType::Shared)
            .with_dead_letter_policy(dead_letter_policy)
            .with_nack_redelivery_delay(Duration::from_millis(1))
            .build()
            .await
            .unwrap();

        println!("created consumer");

        println!("creating second consumer that consumes from the DLQ");
        let mut dlq_consumer: Consumer<TestData, _> = client
            .clone()
            .consumer()
            .with_topic(dead_letter_topic)
            .with_subscription("dead_letter_topic")
            .with_subscription_type(SubType::Shared)
            .build()
            .await
            .unwrap();

        println!("created second consumer");

        client.send(&topic, message).await.unwrap().await.unwrap();
        println!("producer sends done");

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();

        println!("got message: {:?}", msg.payload);
        assert_eq!(
            message_data,
            msg.deserialize().unwrap(),
            "we probably received a message from a previous run of the test"
        );
        // Nacking message to send it to DLQ
        consumer.nack(&msg).await.unwrap();

        let dlq_msg = recv_within(&mut dlq_consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();

        println!("got message: {:?}", dlq_msg.payload);
        assert_eq!(
            message_data,
            dlq_msg.deserialize().unwrap(),
            "we probably received a message from a previous run of the test"
        );
        let mut expected_properties = message_metadata.properties;
        expected_properties
            .entry("REAL_TOPIC".to_string())
            .or_insert_with(|| topic.clone());
        expected_properties
            .entry("ORIGIN_MESSAGE_ID".to_string())
            .or_insert_with(|| {
                format!(
                    "{}:{}:{}",
                    msg.message_id().ledger_id,
                    msg.message_id().entry_id,
                    msg.message_id().partition.unwrap_or(-1)
                )
            });
        assert_eq!(
            expected_properties,
            dlq_msg
                .metadata()
                .properties
                .iter()
                .map(|p| (p.key.clone(), p.value.clone()))
                .collect::<HashMap<_, _>>(),
            "message properties should be preserved when the message is sent to the DLQ"
        );
        assert_eq!(
            message_metadata.partition_key,
            dlq_msg.metadata().partition_key,
            "message partition key should be preserved when the message is sent to the DLQ"
        );
        assert_eq!(
            message_metadata.ordering_key,
            dlq_msg.metadata().ordering_key,
            "message ordering key should be preserved when the message is sent to the DLQ"
        );
        assert_eq!(
            message_metadata.event_time,
            dlq_msg.metadata().event_time,
            "message event time should be preserved when the message is sent to the DLQ"
        );
        dlq_consumer.ack(&dlq_msg).await.unwrap();
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letter_queue_batched() {
        use crate::ProducerOptions;

        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";

        let test_id: u16 = rand::random();
        let topic = format!("dead_letter_queue_batched_test_{test_id}");

        let dead_letter_topic = format!("{topic}_dlq");

        let dead_letter_policy = DeadLetterPolicy {
            max_redeliver_count: 1,
            dead_letter_topic: dead_letter_topic.clone(),
        };

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        println!("creating consumer");
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(topic.clone())
            .with_subscription("nack")
            .with_subscription_type(SubType::Shared)
            .with_dead_letter_policy(dead_letter_policy)
            .with_nack_redelivery_delay(Duration::from_millis(1))
            .build()
            .await
            .unwrap();

        println!("created consumer");

        println!("creating second consumer that consumes from the DLQ");
        let mut dlq_consumer: Consumer<TestData, _> = client
            .clone()
            .consumer()
            .with_topic(dead_letter_topic)
            .with_subscription("dead_letter_topic")
            .with_subscription_type(SubType::Shared)
            .build()
            .await
            .unwrap();

        println!("created second consumer");

        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_options(ProducerOptions {
                batch_size: Some(2),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();

        let message_datas = vec![
            (
                TestData {
                    topic: topic.clone(),
                    msg: rand::random(),
                },
                TestMessageMetadata {
                    properties: HashMap::from([
                        ("k_1_1".to_string(), "v_1_1".to_string()),
                        ("k_2_1".to_string(), "v_2_1".to_string()),
                    ]),
                    partition_key: Some("partition_key_1".to_string()),
                    ordering_key: Some(b"ordering_key_1".to_vec()),
                    event_time: Some(rand::random()),
                },
            ),
            (
                TestData {
                    topic: topic.clone(),
                    msg: rand::random(),
                },
                TestMessageMetadata {
                    properties: HashMap::from([
                        ("k_1_2".to_string(), "v_1_2".to_string()),
                        ("k_2_2".to_string(), "v_2_2".to_string()),
                    ]),
                    partition_key: Some("partition_key_2".to_string()),
                    ordering_key: Some(b"ordering_key_2".to_vec()),
                    event_time: Some(rand::random()),
                },
            ),
        ];
        let messages = message_datas
            .iter()
            .map(|(data, metadata)| {
                let mut message = <&TestData>::serialize_message(data).unwrap();
                message.properties = metadata.properties.clone();
                message.partition_key = metadata.partition_key.clone();
                message.ordering_key = metadata.ordering_key.clone();
                message.event_time = metadata.event_time;
                message
            })
            .collect::<Vec<_>>();
        let receipts = producer.send_all(messages).await.unwrap();
        producer.send_batch().await.unwrap();
        try_join_all(receipts).await.unwrap();
        println!("producer sends done");

        for (message_data, message_metadata) in message_datas {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            println!("got message: {:?}", msg.payload);
            assert_eq!(
                message_data,
                msg.deserialize().unwrap(),
                "we probably received a message from a previous run of the test"
            );
            // Nacking message to send it to DLQ
            consumer.nack(&msg).await.unwrap();

            let dlq_msg = recv_within(&mut dlq_consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();
            println!("got message: {:?}", dlq_msg.payload);
            assert_eq!(
                message_data,
                dlq_msg.deserialize().unwrap(),
                "we probably received a message from a previous run of the test"
            );
            let mut expected_properties = message_metadata.properties;
            expected_properties
                .entry("REAL_TOPIC".to_string())
                .or_insert_with(|| topic.clone());
            expected_properties
                .entry("ORIGIN_MESSAGE_ID".to_string())
                .or_insert_with(|| {
                    format!(
                        "{}:{}:{}:{}",
                        msg.message_id().ledger_id,
                        msg.message_id().entry_id,
                        msg.message_id().partition.unwrap_or(-1),
                        msg.message_id().batch_index.unwrap_or(-1)
                    )
                });
            assert_eq!(
                expected_properties,
                dlq_msg
                    .metadata()
                    .properties
                    .iter()
                    .map(|p| (p.key.clone(), p.value.clone()))
                    .collect::<HashMap<_, _>>(),
                "message properties should be preserved when the message is sent to the DLQ"
            );
            assert_eq!(
                message_metadata.partition_key,
                dlq_msg.metadata().partition_key,
                "message partition key should be preserved when the message is sent to the DLQ"
            );
            assert_eq!(
                message_metadata.ordering_key,
                dlq_msg.metadata().ordering_key,
                "message ordering key should be preserved when the message is sent to the DLQ"
            );
            assert_eq!(
                message_metadata.event_time,
                dlq_msg.metadata().event_time,
                "message event time should be preserved when the message is sent to the DLQ"
            );
            dlq_consumer.ack(&dlq_msg).await.unwrap();
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letter_queue_preserves_key_bytes_flag() {
        use base64::Engine;

        let _result = log::set_logger(&TEST_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";

        let test_id: u16 = rand::random();
        let topic = format!("dead_letter_queue_key_bytes_test_{test_id}");
        let raw_key = b"\x00\x01binary-dlq-key";
        let encoded_key = base64::engine::general_purpose::STANDARD.encode(raw_key);

        let message_data = TestData {
            topic: topic.clone(),
            msg: rand::random(),
        };

        let mut message = <&TestData>::serialize_message(&message_data).unwrap();
        message.partition_key = Some(encoded_key.clone());
        message.partition_key_b64_encoded = Some(true);
        message.ordering_key = Some(b"ordering_key".to_vec());

        let dead_letter_topic = format!("{topic}_dlq");
        let dead_letter_policy = DeadLetterPolicy {
            max_redeliver_count: 1,
            dead_letter_topic: dead_letter_topic.clone(),
        };

        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic(topic.clone())
            .with_subscription("nack_key_bytes")
            .with_subscription_type(SubType::Shared)
            .with_dead_letter_policy(dead_letter_policy)
            .with_nack_redelivery_delay(Duration::from_millis(1))
            .build()
            .await
            .unwrap();

        let mut dlq_consumer: Consumer<TestData, _> = client
            .clone()
            .consumer()
            .with_topic(dead_letter_topic)
            .with_subscription("dead_letter_topic_key_bytes")
            .with_subscription_type(SubType::Shared)
            .build()
            .await
            .unwrap();

        client.send(&topic, message).await.unwrap().await.unwrap();

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(message_data, msg.deserialize().unwrap());
        assert!(msg.has_base64_encoded_key());
        assert_eq!(
            msg.key_bytes().unwrap().as_deref(),
            Some(raw_key.as_slice())
        );
        consumer.nack(&msg).await.unwrap();

        let dlq_msg = recv_within(&mut dlq_consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(message_data, dlq_msg.deserialize().unwrap());
        assert_eq!(
            dlq_msg.metadata().partition_key.as_deref(),
            Some(encoded_key.as_str()),
            "Base64 partition key should be preserved when the message is sent to the DLQ"
        );
        assert_eq!(
            dlq_msg.metadata().partition_key_b64_encoded,
            Some(true),
            "partition key b64 flag should be preserved when the message is sent to the DLQ"
        );
        assert!(dlq_msg.has_base64_encoded_key());
        assert_eq!(
            dlq_msg.key_bytes().unwrap().as_deref(),
            Some(raw_key.as_slice())
        );
        dlq_consumer.ack(&dlq_msg).await.unwrap();
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn failover() {
        let _result = log::set_logger(&MULTI_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!("failover_{}", rand::random::<u16>());
        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        let msg_count = 100_u32;
        try_join_all((0..msg_count).map(|i| client.send(&topic, i.to_string())))
            .await
            .unwrap();

        let builder = client
            .consumer()
            .with_subscription("failover")
            .with_topic(&topic)
            .with_subscription_type(SubType::Failover)
            // get earliest messages
            .with_options(ConsumerOptions {
                initial_position: InitialPosition::Earliest,
                ..Default::default()
            });

        let mut consumer_1: Consumer<String, _> = builder.clone().build().await.unwrap();

        let mut consumer_2: Consumer<String, _> = builder.build().await.unwrap();

        let mut consumed_1 = 0_u32;
        let mut consumed_2 = 0_u32;
        let mut pending_1 = Some(consumer_1.next());
        let mut pending_2 = Some(consumer_2.next());
        while consumed_1 + consumed_2 < msg_count {
            let next = select(pending_1.take().unwrap(), pending_2.take().unwrap());
            match timeout(Duration::from_secs(2), next).await.unwrap() {
                Either::Left((msg, pending)) => {
                    consumed_1 += 1;
                    drop(consumer_1.ack(&msg.unwrap().unwrap()));
                    pending_1 = Some(consumer_1.next());
                    pending_2 = Some(pending);
                }
                Either::Right((msg, pending)) => {
                    consumed_2 += 1;
                    drop(consumer_2.ack(&msg.unwrap().unwrap()));
                    pending_1 = Some(pending);
                    pending_2 = Some(consumer_2.next());
                }
            }
        }
        match (consumed_1, consumed_2) {
            (consumed_1, 0) => assert_eq!(consumed_1, msg_count),
            (0, consumed_2) => assert_eq!(consumed_2, msg_count),
            _ => panic!(
                "Expected one consumer to consume all messages. Message count: {msg_count}, consumer_1: {consumed_1} \
                 consumer_2: {consumed_2}"
            ),
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn seek_single_consumer() {
        let _result = log::set_logger(&MULTI_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        log::info!("starting seek test");
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!("seek_{}", rand::random::<u16>());
        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        // send 100 messages and record the starting time
        let msg_count = 100_u32;

        let start_time: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        std::thread::sleep(Duration::from_secs(2));

        println!("this is the starting time: {start_time}");

        try_join_all((0..msg_count).map(|i| client.send(&topic, i.to_string())))
            .await
            .unwrap();
        log::info!("sent all messages");

        let mut consumer_1: Consumer<String, _> = client
            .consumer()
            .with_consumer_name("seek_single_test")
            .with_subscription("seek_single_test")
            .with_subscription_type(SubType::Shared)
            .with_topic(&topic)
            // Ensure we see the messages that were published before subscribing.
            .with_options(ConsumerOptions {
                initial_position: InitialPosition::Earliest,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        log::info!("built the consumer");

        let mut consumed_1 = 0_u32;

        while consumed_1 < msg_count / 2 {
            let msg = recv_within(&mut consumer_1, DEFAULT_RECV_TIMEOUT)
                .await
                .expect("first loop failed to receive");
            let publish_time = msg.metadata().publish_time;
            let data = msg.deserialize().expect("deserialize");
            log::info!(
                "first loop, got {} messages, content: {}, publish time: {}",
                consumed_1 + 1,
                data,
                publish_time
            );
            consumer_1.ack(&msg).await.unwrap();
            consumed_1 += 1;
        }
        log::info!("first loop, received {} messages, so break", consumed_1);

        // // call seek(timestamp), roll back the consumer to start_time
        log::info!("calling seek method");
        // Seek in a separate task, to verify that the seek future is `Send`. See #255.
        let mut consumer_1 = tokio::task::spawn(async move {
            consumer_1
                .seek(None, None, Some(start_time), client)
                .await
                .unwrap();
            consumer_1
        })
        .await
        .unwrap();
        // let mut consumer_2: Consumer<String, _> = client
        // .consumer()
        // .with_consumer_name("seek")
        // .with_subscription("seek")
        // .with_topic(&topic)
        // .build()
        // .await
        // .unwrap();

        // then read the messages again
        log::info!("reading messages again");

        let mut consumed_2 = 0_u32;

        while consumed_2 < msg_count {
            let msg = recv_within(&mut consumer_1, DEFAULT_RECV_TIMEOUT)
                .await
                .expect("second loop failed to receive after seek");
            let publish_time = msg.metadata().publish_time;
            let data = msg.deserialize().expect("deserialize");
            log::info!(
                "second loop, got {} messages, content: {}, publish time: {}",
                consumed_2 + 1,
                data,
                publish_time
            );
            consumer_1.ack(&msg).await.unwrap();
            consumed_2 += 1;
        }
        log::info!("received {} messages in second loop, so break", consumed_2);

        // then check if all messages were received
        assert_eq!(50, consumed_1);
        assert_eq!(100, consumed_2);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn schema_test() {
        #[derive(Serialize, Deserialize)]
        struct TestData {
            age: i32,
            name: String,
        }

        impl SerializeMessage for TestData {
            fn serialize_message(input: Self) -> Result<producer::Message, PulsarError> {
                let payload =
                    serde_json::to_vec(&input).map_err(|e| PulsarError::Custom(e.to_string()))?;
                Ok(producer::Message {
                    payload,
                    ..Default::default()
                })
            }
        }

        impl DeserializeMessage for TestData {
            type Output = Result<TestData, serde_json::Error>;

            fn deserialize_message(payload: &Payload) -> Self::Output {
                serde_json::from_slice(&payload.data)
            }
        }
        let _result = log::set_logger(&MULTI_LOGGER);
        log::set_max_level(LevelFilter::Debug);
        log::info!("starting schema test");
        let addr = "pulsar://127.0.0.1:6650";
        let topic = format!("schema_{}", rand::random::<u16>());
        let client: Pulsar<_> = Pulsar::builder(addr, TokioExecutor).build().await.unwrap();

        let json_schema = serde_json::json!({
          "type": "record",
          "name": "TestRecord",
          "namespace": "com.example",
          "fields": [
            {
              "name": "name",
              "type": "string"
            },
            {
              "name": "age",
              "type": "int"
            }
          ]
        });

        let schema_data = serde_json::to_vec(&json_schema).unwrap();

        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_name("schema producer")
            .with_options(producer::ProducerOptions {
                schema: Some(proto::Schema {
                    r#type: proto::schema::Type::Json as i32,
                    schema_data,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();

        let (tx, rx) = tokio::sync::oneshot::channel::<bool>();

        let join_handle = tokio::spawn(async move {
            let mut consumer: Consumer<TestData, _> = client
                .consumer()
                .with_consumer_name("seek_single_test")
                .with_subscription("seek_single_test")
                .with_subscription_type(SubType::Shared)
                .with_topic(&topic)
                .build()
                .await
                .unwrap();
            log::info!("built the consumer");
            tx.send(true).unwrap();

            if let Ok(msg) = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await {
                let schema_version = msg.payload.metadata.schema_version.clone();
                let schema = consumer
                    .get_schema(&topic, schema_version)
                    .await
                    .unwrap()
                    .unwrap();

                assert_eq!(schema.r#type, proto::schema::Type::Json as i32);
                let schema_resolved: serde_json::Value =
                    serde_json::from_slice(&schema.schema_data).unwrap();
                assert_eq!(json_schema, schema_resolved);

                consumer.ack(&msg).await.unwrap();
            } else {
                panic!("timed out waiting for schema_test message");
            }
        });

        let consumer_created = rx.await.unwrap();
        assert!(consumer_created);

        #[allow(deprecated)]
        producer
            .send(TestData {
                age: 30,
                name: "test".to_string(),
            })
            .await
            .unwrap()
            .await
            .unwrap();

        join_handle.await.unwrap();
    }

    // ── schema_version test helpers ───────────────────────────────────

    #[derive(Serialize, Deserialize)]
    struct SchemaTestData {
        age: i32,
        name: String,
    }

    impl SerializeMessage for SchemaTestData {
        fn serialize_message(input: Self) -> Result<producer::Message, PulsarError> {
            let payload =
                serde_json::to_vec(&input).map_err(|e| PulsarError::Custom(e.to_string()))?;
            Ok(producer::Message {
                payload,
                ..Default::default()
            })
        }
    }

    impl DeserializeMessage for SchemaTestData {
        type Output = Result<SchemaTestData, serde_json::Error>;

        fn deserialize_message(payload: &Payload) -> Self::Output {
            serde_json::from_slice(&payload.data)
        }
    }

    fn test_json_schema(name: &str) -> Vec<u8> {
        let json_schema = serde_json::json!({
          "type": "record",
          "name": name,
          "namespace": "com.example",
          "fields": [
            { "name": "name", "type": "string" },
            { "name": "age", "type": "int" }
          ]
        });
        serde_json::to_vec(&json_schema).unwrap()
    }

    fn init_logger() {
        let _result = log::set_logger(&MULTI_LOGGER);
        log::set_max_level(LevelFilter::Debug);
    }

    async fn new_client() -> Pulsar<TokioExecutor> {
        let addr = "pulsar://127.0.0.1:6650";
        Pulsar::builder(addr, TokioExecutor).build().await.unwrap()
    }

    /// Build a producer with a JSON schema (and optional extra options like
    /// `batch_size`).
    async fn schema_producer(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        name: &str,
        schema_name: &str,
        extra: impl FnOnce(&mut producer::ProducerOptions),
    ) -> producer::Producer<TokioExecutor> {
        let mut opts = producer::ProducerOptions {
            schema: Some(proto::Schema {
                r#type: proto::schema::Type::Json as i32,
                schema_data: test_json_schema(schema_name),
                ..Default::default()
            }),
            ..Default::default()
        };
        extra(&mut opts);
        client
            .producer()
            .with_topic(topic)
            .with_name(name)
            .with_options(opts)
            .build()
            .await
            .unwrap()
    }

    /// Build an Exclusive consumer that starts from Earliest.
    async fn earliest_consumer<T: DeserializeMessage>(
        client: &Pulsar<TokioExecutor>,
        topic: &str,
        name: &str,
        sub: &str,
    ) -> Consumer<T, TokioExecutor> {
        client
            .consumer()
            .with_consumer_name(name)
            .with_subscription(sub)
            .with_subscription_type(SubType::Exclusive)
            .with_topic(topic)
            .with_options(ConsumerOptions {
                initial_position: InitialPosition::Earliest,
                ..Default::default()
            })
            .build()
            .await
            .unwrap()
    }

    // ── schema_version tests ────────────────────────────────────────

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn schema_version_set_on_produced_messages() {
        init_logger();
        let topic = format!("schema_version_test_{}", rand::random::<u16>());
        let client = new_client().await;

        let mut producer = schema_producer(
            &client,
            &topic,
            "schema_version_producer",
            "SchemaVersionTest",
            |_| {},
        )
        .await;

        let mut consumer: Consumer<SchemaTestData, _> = earliest_consumer(
            &client,
            &topic,
            "schema_version_consumer",
            "schema_version_sub",
        )
        .await;

        #[allow(deprecated)]
        producer
            .send(SchemaTestData {
                age: 30,
                name: "test".to_string(),
            })
            .await
            .unwrap()
            .await
            .unwrap();

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();

        // The producer attaches the schema_version from CommandProducerSuccess
        // when the message does not already have one set.
        assert!(
            msg.payload
                .metadata
                .schema_version
                .as_ref()
                .is_some_and(|sv| !sv.is_empty()),
            "schema_version should be a non-empty byte sequence, got {:?}",
            msg.payload.metadata.schema_version
        );

        consumer.ack(&msg).await.unwrap();
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn schema_version_set_on_batched_messages() {
        init_logger();
        let topic = format!("schema_version_batch_test_{}", rand::random::<u16>());
        let client = new_client().await;

        let mut producer = schema_producer(
            &client,
            &topic,
            "schema_version_batch_producer",
            "SchemaVersionBatchTest",
            |opts| {
                opts.batch_size = Some(2);
            },
        )
        .await;

        let mut consumer: Consumer<SchemaTestData, _> = earliest_consumer(
            &client,
            &topic,
            "schema_version_batch_consumer",
            "schema_version_batch_sub",
        )
        .await;

        // Send 2 messages to trigger batch flush (batch_size=2).
        // Use send_non_blocking to queue both before awaiting receipts,
        // otherwise the deprecated send() method awaits the receipt inline,
        // which deadlocks because the batch won't flush until both messages
        // are queued.
        let receipt1 = producer
            .send_non_blocking(SchemaTestData {
                age: 25,
                name: "batch1".to_string(),
            })
            .await
            .unwrap();
        let receipt2 = producer
            .send_non_blocking(SchemaTestData {
                age: 35,
                name: "batch2".to_string(),
            })
            .await
            .unwrap();
        futures::try_join!(receipt1, receipt2).unwrap();

        let mut schema_versions = Vec::new();
        for _ in 0..2 {
            let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
                .await
                .unwrap();

            let sv = msg.payload.metadata.schema_version.clone();
            assert!(
                sv.is_some(),
                "schema_version should be set on batched messages produced with a schema"
            );
            schema_versions.push(sv.unwrap());

            consumer.ack(&msg).await.unwrap();
        }
        // Both messages in the same batch should carry the same schema_version.
        assert_eq!(
            schema_versions[0], schema_versions[1],
            "both messages in the same batch should carry the same schema_version"
        );
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn user_provided_schema_version_not_overwritten() {
        // A custom SerializeMessage impl that explicitly sets schema_version
        // on the outgoing message. The producer should preserve this value
        // instead of overwriting it with the broker-assigned version.
        #[derive(Serialize, Deserialize)]
        struct DataWithCustomSchemaVersion {
            value: String,
        }

        const CUSTOM_SCHEMA_VERSION: &[u8] = &[42, 42, 42, 42];

        impl SerializeMessage for DataWithCustomSchemaVersion {
            fn serialize_message(input: Self) -> Result<producer::Message, PulsarError> {
                let payload =
                    serde_json::to_vec(&input).map_err(|e| PulsarError::Custom(e.to_string()))?;
                Ok(producer::Message {
                    payload,
                    schema_version: Some(CUSTOM_SCHEMA_VERSION.to_vec()),
                    ..Default::default()
                })
            }
        }

        impl DeserializeMessage for DataWithCustomSchemaVersion {
            type Output = Result<DataWithCustomSchemaVersion, serde_json::Error>;

            fn deserialize_message(payload: &Payload) -> Self::Output {
                serde_json::from_slice(&payload.data)
            }
        }

        init_logger();
        let topic = format!("schema_version_override_test_{}", rand::random::<u16>());
        let client = new_client().await;

        let mut producer = schema_producer(
            &client,
            &topic,
            "schema_version_override_producer",
            "SchemaVersionOverrideTest",
            |_| {},
        )
        .await;

        let mut consumer: Consumer<DataWithCustomSchemaVersion, _> = earliest_consumer(
            &client,
            &topic,
            "schema_version_override_consumer",
            "schema_version_override_sub",
        )
        .await;

        #[allow(deprecated)]
        producer
            .send(DataWithCustomSchemaVersion {
                value: "override_test".to_string(),
            })
            .await
            .unwrap()
            .await
            .unwrap();

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();

        // The user-provided schema_version should be preserved, not replaced
        // by the broker-assigned version.
        assert_eq!(
            msg.payload.metadata.schema_version.as_deref(),
            Some(CUSTOM_SCHEMA_VERSION),
            "user-provided schema_version should not be overwritten by the broker-assigned version"
        );

        consumer.ack(&msg).await.unwrap();
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn schemaless_producer_has_no_schema_version() {
        init_logger();
        let topic = format!("schemaless_sv_test_{}", rand::random::<u16>());
        let client = new_client().await;

        // Producer created without a schema — the broker returns an empty
        // schema_version (Some([])), not a meaningful version byte sequence.
        let mut producer = client
            .producer()
            .with_topic(&topic)
            .with_name("schemaless_sv_producer")
            .build()
            .await
            .unwrap();

        let mut consumer: Consumer<TestData, _> = earliest_consumer(
            &client,
            &topic,
            "schemaless_sv_consumer",
            "schemaless_sv_sub",
        )
        .await;

        #[allow(deprecated)]
        producer
            .send(&TestData {
                topic: "schemaless".to_string(),
                msg: 1,
            })
            .await
            .unwrap()
            .await
            .unwrap();

        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();

        // The broker returns schema_version = Some([]) for schemaless topics,
        // which is distinct from the non-empty version assigned to schema-ed
        // topics. Verify the version is either absent or empty.
        let sv = msg
            .payload
            .metadata
            .schema_version
            .as_deref()
            .unwrap_or(&[]);
        assert!(
            sv.is_empty(),
            "schemaless producer should not carry a non-empty schema_version, got {sv:?}"
        );

        consumer.ack(&msg).await.unwrap();
    }

    /// Waits until the consumer subscribes a second time. It must not stop before.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn subscribes_again(
        consumer: &mut Consumer<TestData, TokioExecutor>,
        broker: &crate::test_utils::FakeBroker,
    ) {
        let subscribed = async {
            while broker.commands(|c| c.subscribe.clone()).len() < 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            next = consumer.next() => panic!("the consumer stopped: {:?}", next.map(|m| m.err())),
            subscribed = tokio::time::timeout(RECOVERY_TIMEOUT, subscribed) => {
                subscribed.expect("the consumer did not subscribe again")
            }
        }
    }

    /// The connection goes silent, but nobody closes it, as when a proxy or a NAT forgets it. A
    /// consumer that waits sends nothing, so only the ping of the client can find out.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_waiting_consumer_leaves_a_silent_connection() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::test_utils::{Answer, FakeBroker};

        let silent = AtomicBool::new(false);
        let broker = FakeBroker::start(move |connection, command| {
            // the flow is the last command of a new consumer
            silent.fetch_or(command.flow.is_some(), Ordering::SeqCst);
            if connection == 0 && silent.load(Ordering::SeqCst) {
                Answer::Bytes(vec![])
            } else {
                Answer::Usual
            }
        })
        .await;
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_connection_retry_options(crate::ConnectionRetryOptions {
                keep_alive: Duration::from_millis(500),
                ..Default::default()
            })
            .with_operation_retry_options(crate::OperationRetryOptions {
                operation_timeout: Duration::from_secs(1),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut consumer = new_consumer(&client, "topic", SubType::Shared, 1000, None).await;
        subscribes_again(&mut consumer, &broker).await;
    }

    /// A consumer that loses its first connection with the first flow. `answer` is for the others.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn reconnecting_consumer(
        max_retries: Option<u32>,
        answer: impl Fn(usize, &crate::message::BaseCommand) -> crate::test_utils::Answer
            + Send
            + Sync
            + 'static,
    ) -> (
        Consumer<TestData, TokioExecutor>,
        crate::test_utils::FakeBroker,
    ) {
        use crate::test_utils::Answer;

        reconnecting_consumer_with(
            None,
            max_retries,
            move |connection, command| match connection {
                0 if command.flow.is_none() => Answer::Usual,
                0 => Answer::CloseConnection,
                _ => answer(connection, command),
            },
        )
        .await
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn reconnecting_consumer_with(
        durable: Option<bool>,
        max_retries: Option<u32>,
        answer: impl Fn(usize, &crate::message::BaseCommand) -> crate::test_utils::Answer
            + Send
            + Sync
            + 'static,
    ) -> (
        Consumer<TestData, TokioExecutor>,
        crate::test_utils::FakeBroker,
    ) {
        let broker = crate::test_utils::FakeBroker::start(answer).await;
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_operation_retry_options(crate::OperationRetryOptions {
                operation_timeout: Duration::from_secs(1),
                retry_delay: Duration::from_millis(100),
                max_retries,
            })
            .build()
            .await
            .unwrap();
        let consumer = client
            .consumer()
            .with_topic("topic")
            .with_subscription("sub")
            .with_subscription_type(SubType::Shared)
            .with_options(ConsumerOptions {
                durable,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        (consumer, broker)
    }

    /// The new subscription gets the unacked messages again. If the delay from before the
    /// reconnection went on, they would come a third time.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_resend_delay_starts_again_after_a_reconnection() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|_, command| match &command.flow {
            Some(flow) => Answer::Bytes(entry_on_the_wire(flow.consumer_id, 0, None)),
            None if command.redeliver_unacknowledged_messages.is_some() => Answer::Bytes(vec![]),
            None => Answer::Usual,
        })
        .await;
        let builder = Pulsar::builder(&broker.url, TokioExecutor);
        let client: Pulsar<_> = builder.build().await.unwrap();
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topic("topic")
            .with_subscription("sub")
            .with_subscription_type(SubType::Shared)
            .with_unacked_message_resend_delay(Some(Duration::from_secs(1)))
            .build()
            .await
            .unwrap();
        let resends = |connection| {
            let resends = broker.commands(|c| c.redeliver_unacknowledged_messages.clone());
            resends
                .iter()
                .filter(|(number, _)| *number == connection)
                .count()
        };

        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        let connection = client.manager.get_base_connection().await.unwrap();
        connection.sender().simulate_writer_failure();
        // the application does not take the message of the new subscription for a while
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(reconnections(&broker), 1);
        assert_eq!(resends(1), 0);

        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        let resend = async {
            while resends(1) == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let resend = tokio::time::timeout(DEFAULT_RECV_TIMEOUT, resend).await;
        resend.expect("no resend of a message without an ack");
    }

    /// The connections that the broker got, without the first one.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn reconnections(broker: &crate::test_utils::FakeBroker) -> usize {
        broker.commands(|c| c.connect.clone()).len() - 1
    }

    /// A proxy or a load balancer without its broker accepts connections and closes them. As
    /// `testConsumerReconnect` of the Java client.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_goes_on_after_some_failed_reconnections() {
        use crate::test_utils::Answer;

        let (mut consumer, broker) =
            reconnecting_consumer(None, |connection, _| match connection {
                1..=5 => Answer::CloseConnection,
                _ => Answer::Usual,
            })
            .await;
        subscribes_again(&mut consumer, &broker).await;
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_goes_on_after_a_connection_that_ends_before_its_flow() {
        use crate::test_utils::Answer;

        // the client does not always see the end before its flow, so some connections end that way
        const LOST: usize = 8;
        let (mut consumer, broker) =
            reconnecting_consumer(None, |connection, command| match connection {
                1..=LOST if command.subscribe.is_some() => Answer::UsualThenClose,
                _ => Answer::Usual,
            })
            .await;
        let flows_again = async {
            while !broker.commands(|c| c.flow).iter().any(|(n, _)| *n > LOST) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            next = consumer.next() => panic!("the consumer stopped: {:?}", next.map(|m| m.err())),
            flow = tokio::time::timeout(RECOVERY_TIMEOUT, flows_again) => flow.unwrap(),
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_stops_when_its_retries_are_exhausted() {
        use crate::test_utils::Answer;

        let (mut consumer, broker) =
            reconnecting_consumer(Some(2), |_, _| Answer::CloseConnection).await;
        let start = std::time::Instant::now();
        let next = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next()).await;
        let error = next.expect("the consumer still tries").unwrap();
        assert!(error.is_err());
        // the pause before each of the two retries
        assert!(start.elapsed() >= Duration::from_millis(200));
        let next = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next()).await;
        assert!(next.unwrap().is_none());
        assert_eq!(reconnections(&broker), 3);
    }

    /// The broker refuses each second subscription with an error that needs a new lookup.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_retries_count_all_attempts_of_a_reconnection() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::{proto::ServerError, test_utils::Answer};

        let refusals = AtomicUsize::new(0);
        let (mut consumer, broker) =
            reconnecting_consumer(Some(3), move |_, command| match &command.subscribe {
                Some(subscribe) => {
                    let error = match refusals.fetch_add(1, Ordering::Relaxed) % 2 {
                        0 => ServerError::ServiceNotReady,
                        _ => ServerError::MetadataError,
                    };
                    Answer::Bytes(crate::test_utils::refusal(subscribe.request_id, error))
                }
                None => Answer::Usual,
            })
            .await;
        let next = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next()).await;
        assert!(next.expect("the consumer still tries").unwrap().is_err());
        // the first subscription, one attempt and three retries
        assert_eq!(broker.commands(|c| c.subscribe.clone()).len(), 1 + 1 + 3);
    }

    /// The application must know why, for example to ask for a new token.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_stops_with_the_reason_if_its_login_is_refused_too_often() {
        use crate::{error::ServiceDiscoveryError, proto::ServerError, test_utils::Answer};

        let (mut consumer, broker) = reconnecting_consumer(Some(2), |_, _| {
            Answer::Bytes(crate::test_utils::refusal(
                0,
                ServerError::AuthenticationError,
            ))
        })
        .await;
        let next = tokio::time::timeout(RECOVERY_TIMEOUT, consumer.next()).await;
        match next.expect("the consumer still tries").unwrap().err() {
            Some(Error::ServiceDiscovery(ServiceDiscoveryError::Connection(
                crate::error::ConnectionError::PulsarError(
                    Some(ServerError::AuthenticationError),
                    _,
                ),
            ))) => {}
            other => panic!("expected the answer of the broker, got {other:?}"),
        }
        assert_eq!(reconnections(&broker), 3);
    }

    /// The login worked before, so the login server or the broker can have a short problem. As
    /// `testConsumerReconnect` of the Java client, but with a refusal of the login and of the lookup.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_goes_on_after_a_refused_login() {
        use std::sync::atomic::Ordering;

        use crate::{
            proto::{command_lookup_topic_response::LookupType, ServerError},
            test_utils::{encode, lookup_answer, refusal, Answer},
        };

        const REFUSED: std::ops::Range<usize> = 1..4;
        for (login_error, lookup_error) in [
            (
                ServerError::AuthenticationError,
                ServerError::AuthenticationError,
            ),
            (
                ServerError::AuthorizationError,
                ServerError::AuthorizationError,
            ),
            // too many connections, and any error without a number of its own
            (ServerError::NotAllowedError, ServerError::UnknownError),
        ] {
            let lookups = std::sync::atomic::AtomicUsize::new(0);
            let (mut consumer, broker) = reconnecting_consumer(None, move |connection, command| {
                if REFUSED.contains(&connection) {
                    return Answer::Bytes(refusal(0, login_error));
                }
                match &command.lookup_topic {
                    Some(lookup) if lookups.fetch_add(1, Ordering::Relaxed) < 2 => {
                        let mut answer =
                            lookup_answer(lookup.request_id, LookupType::Failed, "", false);
                        let response = answer.command.lookup_topic_response.as_mut().unwrap();
                        response.error = Some(lookup_error as i32);
                        Answer::Bytes(encode(answer))
                    }
                    _ => Answer::Usual,
                }
            })
            .await;
            let flows_again = async {
                while broker.commands(|c| c.flow).len() < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::select! {
                next = consumer.next() => {
                    panic!("{login_error:?}: the consumer stopped: {:?}", next.map(|m| m.err()))
                }
                flow = tokio::time::timeout(RECOVERY_TIMEOUT, flows_again) => flow.unwrap(),
            }
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_does_not_flood_a_broker_that_ends_each_connection() {
        use crate::test_utils::Answer;

        let start = std::time::Instant::now();
        let (_consumer, broker) = reconnecting_consumer(None, |_, command| match &command.flow {
            Some(_) => Answer::CloseConnection,
            None => Answer::Usual,
        })
        .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let reconnections = reconnections(&broker);
        // short pauses first, then one retry delay each
        let expected = 5 + start.elapsed().as_millis() as usize / 100;
        assert!(reconnections <= expected, "{reconnections} reconnections");
        // without a limit for the pauses, it would be 8
        assert!(reconnections > 10, "only {reconnections} reconnections");
    }

    /// The command with which the broker closes a consumer, but not its connection.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn close_of_the_broker(consumer_id: u64) -> crate::test_utils::Answer {
        crate::test_utils::Answer::Bytes(crate::test_utils::encode(crate::message::Message {
            command: proto::BaseCommand {
                r#type: proto::base_command::Type::CloseConsumer as i32,
                close_consumer: Some(proto::CommandCloseConsumer {
                    consumer_id,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }))
    }

    /// The other clients wait at least 100 ms before each new subscription.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_does_not_flood_a_broker_that_closes_it_each_time() {
        use crate::test_utils::Answer;

        let start = std::time::Instant::now();
        let (_consumer, broker) =
            reconnecting_consumer_with(None, None, |_, command| match &command.flow {
                Some(flow) => close_of_the_broker(flow.consumer_id),
                None => Answer::Usual,
            })
            .await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let subscriptions = broker.commands(|c| c.subscribe.clone()).len();
        // the first one, and then one each 100 ms
        let expected = 6 + start.elapsed().as_millis() as usize / 100;
        assert!(subscriptions <= expected, "{subscriptions} subscriptions");
        assert!(subscriptions > 3, "the consumer does not go on");
    }

    /// The pauses got long, and then a subscription worked for some time. An unload ends it, and
    /// right after that the broker stops.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_pauses_are_short_again_after_a_subscription_that_worked() {
        use std::sync::atomic::{AtomicU64, Ordering};

        use crate::test_utils::{Answer, FakeBroker};

        // the connection with this number works until the application acks
        const WORKS: usize = 7;
        let flows = AtomicU64::new(0);
        let broker =
            FakeBroker::start(
                move |connection, command| match (&command.flow, &command.ack) {
                    (Some(_), _) if connection < WORKS => Answer::CloseConnection,
                    (Some(_), _)
                        if connection == WORKS && flows.fetch_add(1, Ordering::Relaxed) == 1 =>
                    {
                        Answer::CloseConnection
                    }
                    (_, Some(ack)) => close_of_the_broker(ack.consumer_id),
                    _ => Answer::Usual,
                },
            )
            .await;
        let retry_delay = Duration::from_millis(1000);
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_operation_retry_options(crate::OperationRetryOptions {
                retry_delay,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut consumer = new_consumer(&client, "topic", SubType::Shared, 10, None).await;
        let until = |connection, flows| {
            let count = move |broker: &FakeBroker| {
                let all = broker.commands(|c| c.flow);
                all.iter()
                    .filter(|(number, _)| *number == connection)
                    .count()
            };
            let broker = &broker;
            async move {
                let flows = async {
                    while count(broker) < flows {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::time::timeout(RECOVERY_TIMEOUT, flows)
                    .await
                    .unwrap_or_else(|_| panic!("no flow on connection {connection}"));
            }
        };
        until(WORKS, 1).await;
        tokio::time::sleep(retry_delay + Duration::from_millis(100)).await;

        let id = proto::MessageIdData::default();
        consumer.ack_with_id("topic", id).await.unwrap();
        until(WORKS, 2).await;
        let end = std::time::Instant::now();
        until(WORKS + 1, 1).await;
        let pause = end.elapsed();
        assert!(pause < retry_delay / 2, "a pause of {pause:?}");
    }

    /// Any pause would take 500 ms here.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_reconnects_at_once_after_a_subscription_that_worked() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|_, command| match &command.ack {
            Some(_) => Answer::CloseConnection,
            None => Answer::Usual,
        })
        .await;
        let pause = Duration::from_millis(500);
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_operation_retry_options(crate::OperationRetryOptions {
                retry_delay: pause,
                ..Default::default()
            })
            .with_connection_retry_options(crate::ConnectionRetryOptions {
                min_backoff: pause,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut consumer = new_consumer(&client, "topic", SubType::Shared, 10, None).await;
        tokio::time::sleep(pause + Duration::from_millis(100)).await;

        let id = proto::MessageIdData::default();
        consumer.ack_with_id("topic", id).await.unwrap();
        let start = std::time::Instant::now();
        while broker.commands(|c| c.subscribe.clone()).len() < 2 {
            assert!(start.elapsed() < pause, "the consumer waits");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The first connection ends soon after the subscription, so there is a pause before the next.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn requests_during_the_pause_after_an_early_end_reach_the_broker() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|connection, command| match &command.flow {
            Some(flow) if connection == 0 => {
                Answer::Bytes(entry_on_the_wire(flow.consumer_id, 0, None))
            }
            _ if command.ack.is_some() => Answer::Bytes(vec![]),
            _ => Answer::Usual,
        })
        .await;
        let client: Pulsar<_> = Pulsar::builder(&broker.url, TokioExecutor)
            .with_connection_retry_options(crate::ConnectionRetryOptions {
                min_backoff: Duration::from_millis(500),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let mut consumer = new_consumer(&client, "topic", SubType::Shared, 10, None).await;
        let message = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        let connection = client.manager.get_base_connection().await.unwrap();
        connection.sender().simulate_writer_failure();
        tokio::time::sleep(Duration::from_millis(100)).await;

        consumer.ack(&message.unwrap()).await.unwrap();
        let checked = consumer.check_connection().await;
        checked.expect("not the new connection");
        let connection = client.manager.get_base_connection().await.unwrap();
        connection.sender().simulate_writer_failure();
        tokio::time::sleep(Duration::from_millis(100)).await;

        // the pause is longer now, and the last ack still goes out
        let acks = || broker.commands(|c| c.ack.clone()).len();
        let before = acks();
        let last = proto::MessageIdData {
            ledger_id: 1,
            entry_id: 1,
            ..Default::default()
        };
        consumer.ack_with_id("topic", last).await.unwrap();
        drop(consumer);
        let last_ack = async {
            while acks() == before {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let last_ack = tokio::time::timeout(DEFAULT_RECV_TIMEOUT, last_ack).await;
        last_ack.expect("the last ack is lost");
    }

    /// The usual answers, but no broker has the topic yet, so a lookup goes on without an end.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn no_broker_has_the_topic(command: &crate::message::BaseCommand) -> crate::test_utils::Answer {
        use crate::{
            proto::{command_lookup_topic_response::LookupType, ServerError},
            test_utils::{encode, lookup_answer, Answer},
        };

        let Some(lookup) = &command.lookup_topic else {
            return Answer::Usual;
        };
        let mut answer = lookup_answer(lookup.request_id, LookupType::Failed, "", false);
        let response = answer.command.lookup_topic_response.as_mut().unwrap();
        response.error = Some(ServerError::ServiceNotReady as i32);
        Answer::Bytes(encode(answer))
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_can_close_while_it_has_no_connection() {
        use crate::test_utils::Answer;

        #[derive(Clone, Copy, Debug)]
        enum Missing {
            Connection,
            // one long attempt
            Topic,
            // the connection works, but does not know the consumer
            Subscription,
        }

        for missing in [Missing::Connection, Missing::Topic, Missing::Subscription] {
            let (mut consumer, broker) = reconnecting_consumer(None, move |_, command| {
                match (missing, &command.subscribe) {
                    (Missing::Connection, _) => Answer::CloseConnection,
                    (Missing::Subscription, Some(subscribe)) => {
                        let error = crate::proto::ServerError::MetadataError;
                        Answer::Bytes(crate::test_utils::refusal(subscribe.request_id, error))
                    }
                    (Missing::Topic, _) => no_broker_has_the_topic(command),
                    _ => Answer::Usual,
                }
            })
            .await;
            let attempts = || match missing {
                Missing::Connection => reconnections(&broker),
                Missing::Topic => broker.commands(|c| c.lookup_topic.clone()).len(),
                Missing::Subscription => broker.commands(|c| c.subscribe.clone()).len(),
            };
            let some_attempts = async {
                while attempts() < 4 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let some_attempts = tokio::time::timeout(RECOVERY_TIMEOUT, some_attempts).await;
            some_attempts.expect("the consumer does not try again");
            let closed = tokio::time::timeout(Duration::from_secs(5), consumer.close()).await;
            // the broker does not know the consumer
            let closed = closed.expect("still waiting for a connection");
            assert!(
                closed.is_err(),
                "no {missing:?}: closed, but it subscribes again"
            );

            drop(consumer);
            // the operation timeout, and some time to spare
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let last = attempts();
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(attempts(), last, "still tries to reconnect");
        }
    }

    /// The broker closes the consumer of the first topic, and then refuses it.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_topic_without_a_subscription_does_not_keep_the_others_open() {
        use crate::{
            message::{proto, BaseCommand, Message},
            test_utils::{encode, refusal, Answer, FakeBroker},
        };

        let first = std::sync::Mutex::new(None);
        let broker = FakeBroker::start(move |_, command| {
            let mut first = first.lock().unwrap();
            match command {
                BaseCommand {
                    subscribe: Some(subscribe),
                    ..
                } if subscribe.topic.ends_with("first") => {
                    if first.replace(subscribe.consumer_id).is_some() {
                        let error = proto::ServerError::MetadataError;
                        return Answer::Bytes(refusal(subscribe.request_id, error));
                    }
                }
                BaseCommand {
                    flow: Some(flow), ..
                } if *first == Some(flow.consumer_id) => {
                    let command = BaseCommand {
                        r#type: proto::base_command::Type::CloseConsumer as i32,
                        close_consumer: Some(proto::CommandCloseConsumer {
                            consumer_id: flow.consumer_id,
                            ..Default::default()
                        }),
                        ..Default::default()
                    };
                    let payload = None;
                    return Answer::Bytes(encode(Message { command, payload }));
                }
                _ => {}
            }
            Answer::Usual
        })
        .await;
        let builder = Pulsar::builder(&broker.url, TokioExecutor);
        let client: Pulsar<_> = builder.build().await.unwrap();
        let mut consumer: Consumer<TestData, _> = client
            .consumer()
            .with_topics(["first", "second"])
            .with_subscription("sub")
            .build()
            .await
            .unwrap();
        let subscriptions = || broker.commands(|c| c.subscribe.clone());
        let refused = async {
            while subscriptions().len() < 3 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let refused = tokio::time::timeout(RECOVERY_TIMEOUT, refused).await;
        refused.expect("the consumer does not subscribe again");

        let closed = tokio::time::timeout(DEFAULT_RECV_TIMEOUT, consumer.close()).await;
        assert!(closed.expect("still waiting for the first topic").is_err());
        let second = subscriptions().into_iter().map(|(_, s)| s);
        let second = second.filter(|s| s.topic.ends_with("second"));
        let second: Vec<_> = second.map(|s| s.consumer_id).collect();
        let closed = broker.commands(|c| Some(c.close_consumer.as_ref()?.consumer_id));
        assert!(closed.iter().any(|(_, id)| second == [*id]), "{closed:?}");
    }

    /// For example, the broker loads the topic, or too many clients come back at the same time.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_goes_on_after_a_temporary_refusal() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::{proto::ServerError, test_utils::Answer};

        for error in [
            ServerError::MetadataError,
            ServerError::PersistenceError,
            ServerError::TooManyRequests,
            ServerError::UnknownError,
            ServerError::AuthorizationError,
            ServerError::NotAllowedError,
        ] {
            let refusals = AtomicUsize::new(0);
            let (mut consumer, broker) =
                reconnecting_consumer(None, move |_, command| match &command.subscribe {
                    Some(subscribe) if refusals.fetch_add(1, Ordering::Relaxed) < 3 => {
                        Answer::Bytes(crate::test_utils::refusal(subscribe.request_id, error))
                    }
                    _ => Answer::Usual,
                })
                .await;
            let flows_again = async {
                while broker.commands(|c| c.flow).len() < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::select! {
                next = consumer.next() => {
                    panic!("{error:?}: the consumer stopped: {:?}", next.map(|m| m.err()))
                }
                flow = tokio::time::timeout(RECOVERY_TIMEOUT, flows_again) => flow.unwrap(),
            }
        }
    }

    /// A proxy without its broker refuses the login, and a broker with too much work the lookup.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_goes_on_after_a_temporary_refusal_before_its_subscription() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::{
            proto::{command_lookup_topic_response::LookupType, ServerError},
            test_utils::{encode, lookup_answer, refusal, Answer},
        };

        for login in [true, false] {
            let refusals = AtomicUsize::new(0);
            let (mut consumer, broker) = reconnecting_consumer(None, move |_, command| {
                let refused = || refusals.fetch_add(1, Ordering::Relaxed) < 3;
                let lookup = command.lookup_topic.as_ref();
                match lookup.map(|lookup| lookup.request_id) {
                    None if login && command.connect.is_some() && refused() => {
                        Answer::Bytes(refusal(0, ServerError::ServiceNotReady))
                    }
                    Some(id) if !login && refused() => {
                        let mut answer = lookup_answer(id, LookupType::Failed, "", false);
                        let response = answer.command.lookup_topic_response.as_mut().unwrap();
                        response.error = Some(ServerError::TooManyRequests as i32);
                        Answer::Bytes(encode(answer))
                    }
                    _ => Answer::Usual,
                }
            })
            .await;
            subscribes_again(&mut consumer, &broker).await;
        }
    }

    /// The attempt goes on for the operation timeout after the application dropped the consumer.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_last_acks_of_a_dropped_consumer_reach_the_broker() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::test_utils::Answer;

        let back = std::sync::Arc::new(AtomicBool::new(false));
        let is_back = back.clone();
        let (mut consumer, broker) =
            reconnecting_consumer_with(None, None, move |connection, command| {
                match (connection, &command.flow) {
                    (0, Some(flow)) => {
                        let entry = |id| entry_on_the_wire(flow.consumer_id, id, None);
                        Answer::Bytes((0..2).flat_map(entry).collect())
                    }
                    (0, None) if command.ack.is_some() => Answer::CloseConnection,
                    (0, None) => Answer::Usual,
                    _ if is_back.load(Ordering::Relaxed) => Answer::Usual,
                    _ => no_broker_has_the_topic(command),
                }
            })
            .await;
        let first = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        let second = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
        consumer.ack(&first.unwrap()).await.unwrap(); // ends the connection
        let outage = async {
            while reconnections(&broker) < 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(RECOVERY_TIMEOUT, outage)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        consumer.ack(&second.unwrap()).await.unwrap();
        drop(consumer);
        // less than the operation timeout of 1 s
        tokio::time::sleep(Duration::from_millis(300)).await;
        back.store(true, Ordering::Relaxed);

        let acked = async {
            let entry = |ack: proto::CommandAck| ack.message_id[0].entry_id;
            while !broker
                .commands(|c| c.ack.clone().map(entry))
                .iter()
                .any(|(connection, entry)| *connection > 0 && *entry == 1)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let acked = tokio::time::timeout(Duration::from_secs(3), acked).await;
        assert!(acked.is_ok(), "the broker did not get the last ack");
    }

    /// The broker ignores an ack before the new subscription, and would send the message again.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn an_ack_during_an_outage_reaches_the_broker() {
        use crate::test_utils::Answer;

        const OUTAGE: usize = 10;
        for durable in [true, false] {
            let (mut consumer, broker) =
                reconnecting_consumer_with(Some(durable), None, |connection, command| {
                    match (connection, &command.flow) {
                        (0, Some(flow)) => {
                            let entry = |id| entry_on_the_wire(flow.consumer_id, id, None);
                            Answer::Bytes((0..2).flat_map(entry).collect())
                        }
                        (0, None) if command.ack.is_some() => Answer::CloseConnection,
                        (1..OUTAGE, _) => Answer::CloseConnection,
                        _ => Answer::Usual,
                    }
                })
                .await;
            let first = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
            let second = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT).await;
            consumer.ack(&first.unwrap()).await.unwrap(); // ends the connection
            let outage = async {
                while reconnections(&broker) < 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(RECOVERY_TIMEOUT, outage)
                .await
                .unwrap();
            consumer.ack(&second.unwrap()).await.unwrap();

            let entries = || {
                let acks = broker.commands(|c| c.ack.clone());
                let new = acks.into_iter().filter(|(n, _)| *n >= OUTAGE);
                let entries = new
                    .flat_map(|(_, ack)| ack.message_id)
                    .map(|id| id.entry_id);
                entries.collect::<Vec<_>>()
            };
            let acked = async {
                while !entries().contains(&1) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            let acked = tokio::time::timeout(RECOVERY_TIMEOUT, acked).await;
            assert!(acked.is_ok(), "durable: {durable}, acked: {:?}", entries());
        }
    }

    /// Both consumers must also get some keys when they subscribe again. As
    /// `TestConsumerKeyShared` of the Go client.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn key_shared_gives_each_key_to_one_consumer_also_after_a_reconnection() {
        const KEYS: u32 = 20;
        let client = crate::test_utils::new_pulsar().await;
        let topic = format!("key_shared_owner_{}", rand::random::<u32>());
        let mut first = new_consumer(&client, &topic, SubType::KeyShared, 1000, None).await;
        let mut second = new_consumer(&client, &topic, SubType::KeyShared, 1000, None).await;

        for start in [0, 5 * KEYS] {
            if start > 0 {
                crate::test_utils::unload_topic("public", "default", &topic).await;
                let consumers =
                    |s: &serde_json::Value| Some(s["consumers"].as_array()?.len() as u64);
                wait_for_stat(&topic, consumers, 2).await;
            }
            send_with_keys(&client, &topic, start..start + 5 * KEYS, KEYS).await;

            let (mut of_first, mut of_second) = (Vec::new(), Vec::new());
            while of_first.len() + of_second.len() < 5 * KEYS as usize {
                let (msg, from_first) = recv_from_either(&mut first, &mut second).await;
                let (consumer, numbers) = if from_first {
                    (&mut first, &mut of_first)
                } else {
                    (&mut second, &mut of_second)
                };
                consumer.ack(&msg).await.unwrap();
                let number = msg.deserialize().unwrap().msg;
                // the broker can lose some acks when it unloads the topic
                if number >= start {
                    numbers.push(number);
                }
            }
            let keys =
                |numbers: &[u32]| HashSet::<u32>::from_iter(numbers.iter().map(|n| n % KEYS));
            assert!(
                !of_first.is_empty() && !of_second.is_empty(),
                "one consumer has all keys, from {start}"
            );
            assert!(
                keys(&of_first).is_disjoint(&keys(&of_second)),
                "a key went to both consumers: {of_first:?} and {of_second:?}"
            );
            wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
        }
    }

    /// The application does not get the messages that go to the dead letter topic, but the broker
    /// counts them against the permits. As `TestAvailablePermitsLeak` of the Go client.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letters_give_their_permits_back() {
        const MESSAGES: u32 = 40;
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "dead_letter_permits", MESSAGES, None).await;
        let dead_letter_topic = format!("{topic}_dlq");
        let mut dead_letters =
            new_consumer(&client, &dead_letter_topic, SubType::Shared, 1000, None).await;
        // more messages than it asks for at once
        let mut consumer: Consumer<TestData, _> = batch_consumer(&client, &topic, SubType::Shared)
            .with_batch_size(10)
            .with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: 1,
                dead_letter_topic,
            })
            .build()
            .await
            .unwrap();
        for received in 0..MESSAGES {
            let msg = recv_within(&mut consumer, RECOVERY_TIMEOUT)
                .await
                .unwrap_or_else(|e| panic!("only {received} messages: {e}"));
            consumer.nack(&msg).await.unwrap();
        }
        let moved = HashSet::<u32>::from_iter(recv_all(&mut dead_letters, 40).await);
        assert_eq!(moved.len(), MESSAGES as usize, "missing dead letters");

        let last = test_data(&topic, MESSAGES);
        client.send(&topic, &last).await.unwrap().await.unwrap();
        let msg = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .expect("the consumer has no permits left");
        assert_eq!(msg.deserialize().unwrap().msg, MESSAGES);
    }

    /// The other messages are not late yet, and each time that the broker sends them again brings
    /// them closer to the dead letter topic. As
    /// `testRemoveExpiredMessagesFromQueueMatchesAckTimeoutIds` of the Java client.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn an_expired_message_does_not_bring_back_the_others() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "resend_only_expired", 2, None).await;
        let delay = Some(Duration::from_secs(6));
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, delay).await;
        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let second = recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(second.deserialize().unwrap().msg, 1);

        // the first one comes after 6 s, when the second one still has more than 4 s left
        let (numbers, messages) = recv_exactly(&mut consumer, 1).await;
        assert_eq!(numbers, [0]);
        consumer.ack(&messages[0]).await.unwrap();
        consumer.ack(&second).await.unwrap();
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }

    /// Each request makes the broker count one more delivery, and after some of them the message
    /// goes to the dead letter topic.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn an_expired_message_is_asked_for_once() {
        let client = crate::test_utils::new_pulsar().await;
        let topic = topic_with_messages(&client, "resend_once", 1, None).await;
        let delay = Some(Duration::from_secs(2));
        let mut consumer = new_consumer(&client, &topic, SubType::Shared, 1000, delay).await;
        recv_within(&mut consumer, DEFAULT_RECV_TIMEOUT)
            .await
            .unwrap();
        // the application is still busy when the message comes again
        tokio::time::sleep(Duration::from_secs(6)).await;

        let (_, messages) = recv_exactly(&mut consumer, 1).await;
        assert_eq!(messages[0].redelivery_count(), 1);
        consumer.ack(&messages[0]).await.unwrap();
        wait_for_stat(&topic, |s| s["msgBacklog"].as_u64(), 0).await;
    }
}
