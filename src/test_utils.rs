#[cfg(test)]
use crate::{client::Pulsar, executor::TokioExecutor};

/// Wrapper for the Tokio executor
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
#[cfg(test)]
pub async fn new_pulsar() -> Pulsar<TokioExecutor> {
    use log::LevelFilter;

    use crate::tests::TEST_LOGGER;

    let _result = log::set_logger(&TEST_LOGGER);
    log::set_max_level(LevelFilter::Debug);

    Pulsar::builder("pulsar://127.0.0.1:6650", TokioExecutor)
        .build()
        .await
        .unwrap()
}

#[cfg(test)]
pub(crate) async fn create_partitioned_topic(
    tenant: &str,
    namespace: &str,
    topic_name: &str,
    num_partitions: u32,
) {
    use reqwest::Client;

    let create_partitioned_topic_url = format!(
        "http://127.0.0.1:8080/admin/v2/persistent/{tenant}/{namespace}/{topic_name}/partitions"
    );
    let client = Client::new();
    let response = client
        .put(create_partitioned_topic_url)
        .json(&num_partitions.to_string())
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
}

/// Drops what `create` returns at each of its steps, from the first one until it finishes. Many at
/// once, so that the broker gets a creation and its close together.
#[cfg(test)]
pub(crate) async fn drop_at_each_step<F: std::future::Future>(create: impl Fn() -> F) {
    use std::task::Poll;

    use futures::{future::poll_fn, stream::FuturesUnordered, StreamExt};

    for last_step in 0.. {
        // each one is polled only when it can go on
        let creations: FuturesUnordered<_> = (0..30)
            .map(|_| {
                let mut creation = Box::pin(create());
                let mut step = 0;
                poll_fn(move |cx| {
                    let finished = creation.as_mut().poll(cx).is_ready();
                    if finished || step == last_step {
                        return Poll::Ready(finished);
                    }
                    step += 1;
                    Poll::Pending
                })
            })
            .collect();
        let finished: Vec<bool> = creations.collect().await;
        if !finished.contains(&false) {
            return;
        }
    }
}

/// Unloads a topic, which makes the broker close its producers and consumers.
#[cfg(test)]
pub(crate) async fn unload_topic(tenant: &str, namespace: &str, topic_name: &str) {
    let url = format!(
        "http://127.0.0.1:8080/admin/v2/persistent/{tenant}/{namespace}/{topic_name}/unload"
    );
    let response = reqwest::Client::new().put(url).send().await.unwrap();
    assert!(response.status().is_success());
}

/// Stats of a subscription, as the broker sees them.
#[cfg(test)]
pub(crate) async fn subscription_stats(topic_name: &str, subscription: &str) -> serde_json::Value {
    let url =
        format!("http://127.0.0.1:8080/admin/v2/persistent/public/default/{topic_name}/stats");
    let body = reqwest::get(url).await.unwrap().bytes().await.unwrap();
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    stats["subscriptions"][subscription].clone()
}

/// Compacts a topic, and waits until the broker is done.
#[cfg(test)]
pub(crate) async fn compact_topic(topic_name: &str) {
    let url =
        format!("http://127.0.0.1:8080/admin/v2/persistent/public/default/{topic_name}/compaction");
    let response = reqwest::Client::new().put(&url).send().await.unwrap();
    assert!(response.status().is_success());

    let mut last = serde_json::Value::Null;
    for _ in 0..100 {
        let body = reqwest::get(&url).await.unwrap().bytes().await.unwrap();
        last = serde_json::from_slice(&body).unwrap();
        if last["status"] == "SUCCESS" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("the compaction is not done after 10 s: {last}");
}

/// What a [`FakeBroker`] does with a command.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
pub(crate) enum Answer {
    /// The answer that lets a client go on, for example `Connected` or `Success`.
    Usual,
    /// These bytes, and nothing if there are none.
    Bytes(Vec<u8>),
    /// The usual answer, and right after it the connection closes.
    UsualThenClose,
    CloseConnection,
    /// Reads nothing more, but the connection stays open.
    StopReading,
}

/// A broker on a free local port, for what a real one does not do on request.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
pub(crate) struct FakeBroker {
    pub(crate) url: String,
    /// The commands that it got, each with the number of its connection.
    commands: std::sync::Arc<std::sync::Mutex<Vec<(usize, crate::message::BaseCommand)>>>,
}

#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
impl FakeBroker {
    /// `answer` gets the number of the connection, from 0, and the command.
    pub(crate) async fn start(
        answer: impl Fn(usize, &crate::message::BaseCommand) -> Answer + Send + Sync + 'static,
    ) -> Self {
        use futures::StreamExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("pulsar://{}", listener.local_addr().unwrap());
        let commands = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let broker = FakeBroker {
            url: url.clone(),
            commands: commands.clone(),
        };
        let answer = std::sync::Arc::new(answer);
        tokio::spawn(async move {
            let mut number = 0;
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (answer, commands, url) = (answer.clone(), commands.clone(), url.clone());
                tokio::spawn(async move {
                    let mut framed = tokio_util::codec::Framed::new(stream, crate::message::Codec);
                    while let Some(Ok(request)) = framed.next().await {
                        let command = request.command;
                        let usual = || usual_answer(&command, &url).map_or(vec![], encode);
                        let (bytes, close) = match answer(number, &command) {
                            Answer::Usual => (usual(), false),
                            Answer::Bytes(bytes) => (bytes, false),
                            Answer::UsualThenClose => (usual(), true),
                            Answer::CloseConnection => (vec![], true),
                            Answer::StopReading => std::future::pending().await,
                        };
                        commands.lock().unwrap().push((number, command));
                        if framed.get_mut().write_all(&bytes).await.is_err() || close {
                            break;
                        }
                    }
                });
                number += 1;
            }
        });
        broker
    }

    /// What `select` returns for the commands so far, with the number of their connection.
    pub(crate) fn commands<T>(
        &self,
        select: impl Fn(&crate::message::BaseCommand) -> Option<T>,
    ) -> Vec<(usize, T)> {
        let commands = self.commands.lock().unwrap();
        commands
            .iter()
            .filter_map(|(number, command)| Some((*number, select(command)?)))
            .collect()
    }
}

/// The bytes of a message on the wire.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
pub(crate) fn encode(message: crate::message::Message) -> Vec<u8> {
    use tokio_util::codec::Encoder;

    let mut bytes = Default::default();
    crate::message::Codec.encode(message, &mut bytes).unwrap();
    bytes.to_vec()
}

/// The bytes with which a broker refuses a login or, with its `request_id`, a request.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
pub(crate) fn refusal(request_id: u64, error: crate::proto::ServerError) -> Vec<u8> {
    use crate::proto::{base_command::Type, BaseCommand, CommandError};

    encode(crate::message::Message {
        command: BaseCommand {
            r#type: Type::Error as i32,
            error: Some(CommandError {
                request_id,
                error: error as i32,
                message: "refused by the test".to_owned(),
            }),
            ..Default::default()
        },
        payload: None,
    })
}

/// Like [`encode`], but `TEXT` in the payload becomes `T\xffXT`, which is not UTF-8. The checksum
/// is right.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
pub(crate) fn encode_with_invalid_texts(message: crate::message::Message) -> Vec<u8> {
    let mut bytes = encode(message);
    // 4 bytes for the total size, 4 for the size of the command, and the command. Then 2 for the
    // magic number and 4 for the checksum.
    let command_size = u32::from_be_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let (before, checked) = bytes.split_at_mut(8 + command_size + 6);
    make_texts_invalid(checked);
    let checksum = crate::message::CRC_CASTAGNOLI.checksum(checked);
    let checksum_offset = before.len() - 4;
    before[checksum_offset..].copy_from_slice(&checksum.to_be_bytes());
    bytes
}

/// Makes `T\xffXT` of each `TEXT`. The length stays, so encoded metadata stays right.
#[cfg(test)]
pub(crate) fn make_texts_invalid(bytes: &mut [u8]) {
    for start in 0..bytes.len() {
        if bytes[start..].starts_with(b"TEXT") {
            bytes[start + 1] = 0xff;
        }
    }
}

/// An answer to a lookup.
#[cfg(test)]
pub(crate) fn lookup_answer(
    request_id: u64,
    response: crate::proto::command_lookup_topic_response::LookupType,
    broker_url: &str,
    through_proxy: bool,
) -> crate::message::Message {
    use crate::proto::{base_command::Type, BaseCommand, CommandLookupTopicResponse};

    crate::message::Message {
        command: BaseCommand {
            r#type: Type::LookupResponse as i32,
            lookup_topic_response: Some(CommandLookupTopicResponse {
                request_id,
                response: Some(response as i32),
                broker_service_url: Some(broker_url.to_owned()),
                authoritative: Some(true),
                proxy_through_service_url: Some(through_proxy),
                ..Default::default()
            }),
            ..Default::default()
        },
        payload: None,
    }
}

/// `None` for a command that gets no answer. Panics for a request that is not here, or a test would
/// wait for the operation timeout.
#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
fn usual_answer(
    command: &crate::message::BaseCommand,
    url: &str,
) -> Option<crate::message::Message> {
    use crate::proto::{
        base_command::Type, command_lookup_topic_response::LookupType, BaseCommand,
        CommandConnected, CommandPartitionedTopicMetadataResponse, CommandProducerSuccess,
        CommandSendReceipt, CommandSuccess,
    };

    let answer = if command.connect.is_some() {
        BaseCommand {
            r#type: Type::Connected as i32,
            connected: Some(CommandConnected {
                protocol_version: Some(21),
                ..Default::default()
            }),
            ..Default::default()
        }
    } else if let Some(request) = &command.partition_metadata {
        BaseCommand {
            r#type: Type::PartitionedMetadataResponse as i32,
            partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                request_id: request.request_id,
                partitions: Some(0),
                response: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        }
    } else if let Some(request) = &command.lookup_topic {
        return Some(lookup_answer(
            request.request_id,
            LookupType::Connect,
            url,
            false,
        ));
    } else if let Some(request) = &command.producer {
        BaseCommand {
            r#type: Type::ProducerSuccess as i32,
            producer_success: Some(CommandProducerSuccess {
                request_id: request.request_id,
                producer_name: "producer".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    } else if let Some(send) = &command.send {
        BaseCommand {
            r#type: Type::SendReceipt as i32,
            send_receipt: Some(CommandSendReceipt {
                producer_id: send.producer_id,
                sequence_id: send.sequence_id,
                ..Default::default()
            }),
            ..Default::default()
        }
    } else if command.ping.is_some() {
        return Some(crate::connection::messages::pong());
    } else if command.flow.is_some() || command.ack.is_some() || command.pong.is_some() {
        return None;
    } else {
        let subscribe = command.subscribe.as_ref().map(|r| r.request_id);
        let close_consumer = command.close_consumer.as_ref().map(|r| r.request_id);
        let close_producer = command.close_producer.as_ref().map(|r| r.request_id);
        let request_id = subscribe.or(close_consumer).or(close_producer);
        BaseCommand {
            r#type: Type::Success as i32,
            success: Some(CommandSuccess {
                request_id: request_id
                    .unwrap_or_else(|| panic!("FakeBroker has no answer to {command:?}")),
                ..Default::default()
            }),
            ..Default::default()
        }
    };
    Some(crate::message::Message {
        command: answer,
        payload: None,
    })
}
