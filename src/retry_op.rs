use std::{io::ErrorKind, sync::Arc, time::Instant};

use futures::channel::mpsc::{self, UnboundedReceiver};

use crate::{
    connection::{Connection, ConnectionSender},
    error::{ConnectionError, ConsumerError},
    message::Message,
    proto, BrokerAddress, ConsumerOptions, Error, Executor, ProducerOptions, Pulsar, SubType,
};

/// Waits `retry_delay` after a retryable error, then looks the topic up again. Fails with the
/// error if it is not retryable, if the retries are exhausted, or once `keep_retrying` returns
/// false.
pub async fn handle_retry_error<Exe: Executor>(
    client: &Pulsar<Exe>,
    connection: &mut Arc<Connection<Exe>>,
    addr: &mut BrokerAddress,
    topic: &str,
    operation_name: &str,
    current_retries: u32,
    err: ConnectionError,
    keep_retrying: impl Fn() -> bool,
) -> Result<(), Error> {
    let operation_retry_options = &client.operation_retry_options;
    let (kind, text) = match err {
        ConnectionError::PulsarError(Some(kind), ref text)
            if matches!(
                kind,
                proto::ServerError::ServiceNotReady
                    | proto::ServerError::ConsumerBusy
                    | proto::ServerError::ProducerBusy
                    | proto::ServerError::ProducerBlockedQuotaExceededError
                    | proto::ServerError::ProducerBlockedQuotaExceededException
            ) =>
        {
            (
                kind.as_str_name().to_owned(),
                text.as_ref()
                    .map(|text| format!(" (\"{text}\")"))
                    .unwrap_or_default(),
            )
        }
        ConnectionError::Io(ref kind)
            if matches!(
                kind.kind(),
                ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NotConnected
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::Interrupted
                    | ErrorKind::UnexpectedEof
            ) =>
        {
            (kind.kind().to_string(), "".to_owned())
        }
        err => {
            error!("{operation_name}({topic}) error: {err:?}");
            return Err(err.into());
        }
    };
    if !keep_retrying() {
        debug!("{operation_name}({topic}) answered {kind}{text}, not retrying");
        return Err(err.into());
    }
    if !(operation_retry_options.allow_retry(current_retries)) {
        error!("{operation_name}({topic}) answered {kind}{text}, reached max retries");
        return Err(err.into());
    }
    error!(
        "{operation_name}({topic}) answered {kind}{text}, retrying request after {:?} (max_retries = {:?})",
        operation_retry_options.retry_delay,
        operation_retry_options.max_retries
    );
    client
        .executor
        .delay(operation_retry_options.retry_delay)
        .await;
    if !keep_retrying() {
        debug!("{operation_name}({topic}) answered {kind}{text}, not retrying");
        return Err(err.into());
    }

    *addr = client
        .service_discovery
        .lookup_topic_while(topic, keep_retrying)
        .await?;
    *connection = client.manager.get_connection(addr).await?;
    Ok(())
}

/// Closes a producer or a consumer if its creation is dropped or times out: the broker may create it
/// anyway, and keep it until the connection closes.
struct CreationGuard<Exe: Executor> {
    connection: Arc<Connection<Exe>>,
    id: u64,
    close: fn(&ConnectionSender<Exe>, u64),
    /// whether an attempt waits for its answer
    waiting: bool,
    /// whether an attempt on this connection timed out, so the broker may still work on it
    timed_out: bool,
}

impl<Exe: Executor> CreationGuard<Exe> {
    fn new(
        connection: &Arc<Connection<Exe>>,
        id: u64,
        close: fn(&ConnectionSender<Exe>, u64),
    ) -> Self {
        CreationGuard {
            connection: connection.clone(),
            id,
            close,
            waiting: false,
            timed_out: false,
        }
    }

    /// Closes what an earlier attempt left on another connection. What it left on this one stays
    /// open: until the broker finished that attempt, a close would make it refuse a consumer
    /// (`UnknownError`) or an exclusive producer (`ProducerFenced`), which is not tried again.
    fn start(&mut self, connection: &Arc<Connection<Exe>>) {
        if !Arc::ptr_eq(&self.connection, connection) {
            *self = Self::new(connection, self.id, self.close);
        }
        self.waiting = true;
    }

    fn failed(&mut self, error: &ConnectionError) {
        self.waiting = false;
        self.timed_out |=
            matches!(error, ConnectionError::Io(e) if e.kind() == ErrorKind::TimedOut);
    }

    fn succeeded(&mut self) {
        self.waiting = false;
        self.timed_out = false;
    }
}

impl<Exe: Executor> Drop for CreationGuard<Exe> {
    fn drop(&mut self) {
        if self.waiting || self.timed_out {
            (self.close)(self.connection.sender(), self.id);
        }
    }
}

/// Subscribes the consumer and asks the broker for the first `batch_size` messages.
pub async fn retry_subscribe_consumer<Exe: Executor>(
    client: &Pulsar<Exe>,
    connection: &mut Arc<Connection<Exe>>,
    addr: BrokerAddress,
    topic: &str,
    subscription: &str,
    sub_type: SubType,
    consumer_id: u64,
    consumer_name: &Option<String>,
    options: &ConsumerOptions,
    batch_size: u32,
) -> Result<UnboundedReceiver<Message>, Error> {
    let messages = retry_subscribe_consumer_without_flow(
        client,
        connection,
        addr,
        topic,
        subscription,
        sub_type,
        consumer_id,
        consumer_name,
        options,
        &mut 0,
    )
    .await?;
    send_initial_flow(connection, topic, consumer_id, batch_size).await?;
    Ok(messages)
}

pub async fn send_initial_flow<Exe: Executor>(
    connection: &Connection<Exe>,
    topic: &str,
    consumer_id: u64,
    batch_size: u32,
) -> Result<(), Error> {
    connection
        .sender()
        .send_flow(consumer_id, batch_size)
        .await
        .map_err(|err| {
            error!("TopicConsumer::send_flow({topic}) error: {err:?}");
            Error::Consumer(ConsumerError::Connection(err))
        })
}

/// Subscribes the consumer without asking for messages: the broker sends none until a flow
/// is sent, which lets the caller do work (re-sending acks) before that.
///
/// `current_retries` counts on, so that a caller that tries again has one limit for all attempts.
pub async fn retry_subscribe_consumer_without_flow<Exe: Executor>(
    client: &Pulsar<Exe>,
    connection: &mut Arc<Connection<Exe>>,
    mut addr: BrokerAddress,
    topic: &str,
    subscription: &str,
    sub_type: SubType,
    consumer_id: u64,
    consumer_name: &Option<String>,
    options: &ConsumerOptions,
    current_retries: &mut u32,
) -> Result<UnboundedReceiver<Message>, Error> {
    *connection = client.manager.get_connection(&addr).await?;
    let (resolver, messages) = mpsc::unbounded();
    let mut guard = CreationGuard::new(connection, consumer_id, ConnectionSender::abandon_consumer);
    let start = Instant::now();

    loop {
        warn!(
            "Retry #{current_retries} -> connecting consumer {consumer_id} using connection {:#} to broker {:#} to topic {topic}",
            connection.id(),
            addr.url,
        );
        guard.start(connection);
        match connection
            .sender()
            .subscribe(
                resolver.clone(),
                topic.to_owned(),
                subscription.to_owned(),
                sub_type,
                consumer_id,
                consumer_name.clone(),
                options.clone(),
            )
            .await
        {
            Ok(_) => {
                guard.succeeded();
                if *current_retries > 0 {
                    let dur = (Instant::now() - start).as_secs();
                    info!(
                        "TopicConsumer::subscribe({topic}) success after {} retries over {dur} seconds",
                        *current_retries + 1,
                    );
                }
                break;
            }
            Err(err) => {
                guard.failed(&err);
                handle_retry_error(
                    client,
                    connection,
                    &mut addr,
                    topic,
                    "TopicConsumer::subscribe",
                    *current_retries,
                    err,
                    || true,
                )
                .await?
            }
        }
        *current_retries += 1;
    }
    Ok(messages)
}

pub async fn retry_create_producer<Exe: Executor>(
    client: &Pulsar<Exe>,
    connection: &mut Arc<Connection<Exe>>,
    mut addr: BrokerAddress,
    topic: &String,
    producer_id: u64,
    producer_name: Option<String>,
    options: &ProducerOptions,
    keep_retrying: impl Fn() -> bool,
) -> Result<(String, Option<Vec<u8>>), Error> {
    *connection = client.manager.get_connection(&addr).await?;
    let mut guard = CreationGuard::new(connection, producer_id, ConnectionSender::abandon_producer);
    let mut current_retries = 0u32;
    let start = Instant::now();

    loop {
        warn!(
            "Retry #{current_retries} -> connecting producer {producer_id} using connection {:#} to broker {:#} to topic {topic}",
            connection.id(),
            addr.url,
        );
        guard.start(connection);
        match connection
            .sender()
            .create_producer(
                topic.clone(),
                producer_id,
                producer_name.clone(),
                options.clone(),
            )
            .await
        {
            Ok(partial_success) => {
                let mut schema_version = partial_success.schema_version;
                // If producer is not "ready", the client will avoid to timeout the request
                // for creating the producer. Instead it will wait indefinitely until it gets
                // a subsequent  `CommandProducerSuccess` with `producer_ready==true`.
                if let Some(producer_ready) = partial_success.producer_ready {
                    if !producer_ready {
                        // wait until next commandproducersuccess message has been received
                        trace!("TopicProducer::create({topic}) waiting for exclusive access");
                        let result = connection
                            .sender()
                            .wait_for_exclusive_access(partial_success.request_id)
                            .await;
                        trace!("TopicProducer::create({topic}) received: {result:?}");
                        match result {
                            Ok(success) => {
                                if let Some(new_sv) = success.schema_version {
                                    if schema_version.as_ref() != Some(&new_sv) {
                                        debug!(
                                            "TopicProducer::create({topic}) schema_version \
                                             updated after exclusive access wait"
                                        );
                                        schema_version = Some(new_sv);
                                    }
                                } else if schema_version.is_some() {
                                    warn!(
                                        "TopicProducer::create({topic}) final \
                                         CommandProducerSuccess has no schema_version, \
                                         keeping initial value"
                                    );
                                }
                            }
                            Err(e) => {
                                error!(
                                    "TopicProducer::create({topic}) wait_for_exclusive_access \
                                     failed: {e:?}, proceeding with initial schema_version"
                                );
                            }
                        }
                    }
                }
                if current_retries > 0 {
                    let dur = (std::time::Instant::now() - start).as_secs();
                    log::info!(
                        "TopicProducer::create({topic}) success after {} retries over {dur} seconds",
                        current_retries + 1,
                    );
                }
                guard.succeeded();
                return Ok((partial_success.producer_name, schema_version));
            }
            Err(err) => {
                guard.failed(&err);
                handle_retry_error(
                    client,
                    connection,
                    &mut addr,
                    topic,
                    "TopicProducer::create",
                    current_retries,
                    err,
                    &keep_retrying,
                )
                .await?
            }
        }
        current_retries += 1;
    }
}
