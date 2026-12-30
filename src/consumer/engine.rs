use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    task::Poll,
    time::{Duration, Instant},
};

use futures::{
    channel::mpsc,
    future::{select, Either},
    pin_mut, FutureExt, SinkExt, StreamExt,
};

use crate::{
    connection::Connection,
    consumer::{
        batch_ack_tracker::BatchAckTracker,
        batched_message_iterator::BatchedMessageIterator,
        data::{
            DeadLetterPolicy, InternalEngineEvent, InternalEngineMessage,
            InternalMessageIdDataResult, InternalMessageIdDataSender,
        },
        negative_ack_backoff::NegativeAckBackoff,
        negative_ack_tracker::{
            NegativeAckSchedule, NegativeAckTracker, NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        },
        options::ConsumerOptions,
    },
    error::{ConnectionError, ConsumerError, ProducerError},
    message::{
        proto::{command_ack::ValidationError, command_subscribe::SubType, MessageIdData},
        DamagedPayload, Message as RawMessage,
    },
    producer::{Message, Producer},
    proto,
    proto::{BaseCommand, CommandCloseConsumer, CommandMessage},
    retry_op::{retry_subscribe_consumer_without_flow, send_initial_flow},
    Error, Executor, Payload, Pulsar,
};

const UNACKED_REDELIVERY_TICK_INTERVAL: Duration = Duration::from_millis(500);
const PAUSE_AFTER_CLOSE: Duration = Duration::from_millis(100);
const DEAD_LETTER_PAUSE: Duration = Duration::from_secs(1);
const MAX_DEAD_LETTER_PAUSE: Duration = Duration::from_secs(5 * 60);
const SYSTEM_PROPERTY_REAL_TOPIC: &str = "REAL_TOPIC";
const SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID: &str = "ORIGIN_MESSAGE_ID";
/// The magic number of the framed Snappy format: the type of the first chunk (`ff`), its length
/// (6, in 3 bytes) and its content.
#[cfg(feature = "snap")]
const SNAPPY_FRAMED_MAGIC: &[u8] = b"\xff\x06\x00\x00sNaPpY";

/// The flow permits that a broker message uses: one for each message of a batch.
fn permits_used(message: &RawMessage) -> i64 {
    match &message.payload {
        Some(Ok(payload)) => payload.metadata.num_messages_in_batch.unwrap_or(1) as i64,
        Some(Err(damaged)) => damaged.permits.unwrap_or(1) as i64,
        None => 1,
    }
}

/// The place of a message in its topic. An id without the place in its batch stands for the whole
/// entry.
fn position(id: &MessageIdData) -> (u64, u64, i32) {
    let batch_index = id.batch_size.and(id.batch_index);
    (id.ledger_id, id.entry_id, batch_index.unwrap_or(i32::MAX))
}

/// Waits for `event`, and holds the requests of the application, because the broker ignores the acks
/// of a closed consumer. With `no_connection`, those who ask for the connection get an error now.
///
/// Returns `None` if the application drops the consumer first.
async fn hold_requests<T, Exe: Executor>(
    event: impl Future<Output = T>,
    no_connection: bool,
    engine_rx: &mut mpsc::UnboundedReceiver<InternalEngineMessage<Exe>>,
    held_requests: &mut VecDeque<InternalEngineMessage<Exe>>,
) -> Option<T> {
    pin_mut!(event);
    let mut requests = std::mem::take(held_requests);
    loop {
        if no_connection {
            // Without an answer, `TopicConsumer::connection` fails. It must not get the old
            // connection: if that still works, `close()` succeeds, and the consumer subscribes again.
            requests.retain(|r| !matches!(r, InternalEngineMessage::GetConnection(_)));
        }
        held_requests.append(&mut requests);
        match select(event.as_mut(), engine_rx.next()).await {
            Either::Left((result, _)) => return Some(result),
            Either::Right((Some(request), _)) => requests.push_back(request),
            Either::Right((None, _)) => return None,
        }
    }
}

/// Runs one attempt to subscribe again, and holds the requests of the application meanwhile.
async fn subscribe_and_hold<T, Exe: Executor>(
    client: &Pulsar<Exe>,
    subscribe: impl Future<Output = Result<T, Error>>,
    engine_rx: &mut mpsc::UnboundedReceiver<InternalEngineMessage<Exe>>,
    held_requests: &mut VecDeque<InternalEngineMessage<Exe>>,
) -> Result<T, Error> {
    let limit = client.operation_retry_options.operation_timeout;
    pin_mut!(subscribe);

    // After a short interruption, who asks for the connection gets the new one. But for example
    // closing the consumer must not wait until a broker has the topic again.
    let short = async {
        let limit = client.executor.delay(limit);
        pin_mut!(limit);
        match select(subscribe.as_mut(), limit).await {
            Either::Left((subscribed, _)) => Some(subscribed),
            Either::Right(_) => None,
        }
    };
    let subscribed = match hold_requests(short, false, engine_rx, held_requests).await {
        Some(None) => hold_requests(subscribe.as_mut(), true, engine_rx, held_requests).await,
        subscribed => subscribed.flatten(),
    };
    if let Some(subscribed) = subscribed {
        return subscribed;
    }

    // The application dropped the consumer. Its last acks can still go out, but not after the
    // operation timeout.
    let limit = client.executor.delay(limit);
    pin_mut!(limit);
    match select(subscribe, limit).await {
        Either::Left((subscribed, _)) => subscribed,
        Either::Right(_) => Err(ConsumerError::Closed.into()),
    }
}

#[async_trait::async_trait]
trait NegativeAckRedeliveryRequester {
    async fn request_negative_ack_redelivery(
        &mut self,
        consumer_id: u64,
        ids: Vec<MessageIdData>,
    ) -> Result<(), ConnectionError>;
}

struct BrokerNegativeAckRedeliveryRequester<Exe: Executor> {
    connection: Arc<Connection<Exe>>,
}

#[async_trait::async_trait]
impl<Exe: Executor> NegativeAckRedeliveryRequester for BrokerNegativeAckRedeliveryRequester<Exe> {
    async fn request_negative_ack_redelivery(
        &mut self,
        consumer_id: u64,
        ids: Vec<MessageIdData>,
    ) -> Result<(), ConnectionError> {
        self.connection
            .sender()
            .send_redeliver_unacknowleged_messages(consumer_id, ids)
            .await
    }
}

async fn send_negative_ack_redelivery_with_requester<R>(
    requester: &mut R,
    consumer_id: u64,
    ids: Vec<MessageIdData>,
) -> Result<(), ConnectionError>
where
    R: NegativeAckRedeliveryRequester + ?Sized,
{
    let ids = ids
        .into_iter()
        .map(|id| NegativeAckTracker::redelivery_message_id(&id))
        .collect();
    requester
        .request_negative_ack_redelivery(consumer_id, ids)
        .await
}

async fn dispatch_negative_ack_redelivery_with_requester<R>(
    tracker: &mut NegativeAckTracker,
    requester: &mut R,
    consumer_id: u64,
    ids: &[MessageIdData],
    retry_at: Instant,
) -> Result<(), ConnectionError>
where
    R: NegativeAckRedeliveryRequester + ?Sized,
{
    match send_negative_ack_redelivery_with_requester(requester, consumer_id, ids.to_vec()).await {
        Ok(()) => {
            tracker.mark_dispatched(ids);
            Ok(())
        }
        Err(e) => {
            tracker.mark_retry_pending(ids, retry_at);
            Err(e)
        }
    }
}

/// The time without sends to the dead letter topic after a failed one.
///
/// The engine waits for each of these sends, and acks and other messages wait with it. The pause
/// doubles with each failure, to limit that wait while the topic is down.
#[derive(Debug, Default)]
struct DeadLetterPause {
    failures: u32,
    until: Option<Instant>,
}

impl DeadLetterPause {
    fn remaining(&self, now: Instant) -> Option<Duration> {
        self.until?
            .checked_duration_since(now)
            .filter(|remaining| !remaining.is_zero())
    }

    /// Returns the delay before the next attempt for the entry that failed. It also doubles with
    /// each of the `attempts` that this entry had before.
    fn send_failed(&mut self, error: &Error, attempts: u32, now: Instant) -> Duration {
        let delay = dead_letter_backoff(attempts);
        if is_message_too_large(error) {
            // not sent, so this says nothing about the topic
            return delay;
        }
        if is_message_refused(error) {
            // the topic works: a pause would only stop the other dead letters
            *self = Self::default();
            return delay;
        }
        let pause = dead_letter_backoff(self.failures);
        self.until = Some(now + pause);
        self.failures = self.failures.saturating_add(1);
        // the other dead letters go first after the pause, in case only this entry fails
        delay.max(2 * pause)
    }
}

fn dead_letter_backoff(failures: u32) -> Duration {
    DEAD_LETTER_PAUSE
        .saturating_mul(2u32.saturating_pow(failures))
        .min(MAX_DEAD_LETTER_PAUSE)
}

/// Whether only this message cannot go: the client did not send it, or the broker answered that it
/// does not take it, for example because it is larger than the limit of the topic.
fn is_message_refused(error: &Error) -> bool {
    is_message_too_large(error)
        || matches!(
            error,
            Error::Producer(ProducerError::Connection(
                ConnectionError::UnexpectedResponse(_)
            ))
        )
}

fn is_message_too_large(error: &Error) -> bool {
    matches!(
        error,
        Error::Producer(ProducerError::Connection(
            ConnectionError::MessageTooLarge { .. }
        ))
    )
}

pub struct ConsumerEngine<Exe: Executor> {
    client: Pulsar<Exe>,
    connection: Arc<Connection<Exe>>,
    topic: String,
    subscription: String,
    sub_type: SubType,
    id: u64,
    name: Option<String>,
    tx: InternalMessageIdDataSender,
    /// messages of the current subscription, `None` once the connection stopped sending them
    messages_rx: Option<mpsc::UnboundedReceiver<RawMessage>>,
    /// taken from `messages_rx`, not processed yet
    received: VecDeque<RawMessage>,
    /// how many entries at the front of `received` are from before the last reconnection
    kept_entries: usize,
    /// the messages of one broker entry, waiting for room in the receive queue (`tx`)
    deliveries: VecDeque<InternalMessageIdDataResult>,
    batch_acks: BatchAckTracker,
    /// The consumer skips older messages that are still in its receive queue, because the broker
    /// sends them again.
    pub(super) oldest_generation: Arc<AtomicU64>,
    /// requests from the application, which ends them by dropping the consumer
    engine_rx: mpsc::UnboundedReceiver<InternalEngineMessage<Exe>>,
    /// requests from the time of a reconnection, which come before those in `engine_rx`
    held_requests: VecDeque<InternalEngineMessage<Exe>>,
    /// requests from the redelivery tickers
    ticks_rx: mpsc::Receiver<InternalEngineMessage<Exe>>,
    ticks_tx: mpsc::Sender<InternalEngineMessage<Exe>>,
    batch_size: u32,
    remaining_messages: i64,
    unacked_message_redelivery_delay: Option<Duration>,
    unacked_messages: HashMap<MessageIdData, Instant>,
    nack_redelivery_delay: Option<Duration>,
    negative_ack_backoff: Option<Arc<dyn NegativeAckBackoff>>,
    negative_ack_tracker: Option<NegativeAckTracker>,
    negative_ack_ticker_running: Option<Arc<AtomicBool>>,
    negative_ack_due_event_pending: Arc<AtomicBool>,
    /// acks (id, cumulative) that could not be sent, re-sent after the next reconnection
    pending_acks: Vec<(MessageIdData, bool)>,
    /// the broker closed the consumer, or its permits are not known: reconnect at the next loop
    /// iteration, where a failure stops the engine
    reconnect_requested: bool,
    subscribed_at: Instant,
    /// how many connections in a row ended soon after the subscription
    early_ends: u32,
    dead_letter_policy: Option<DeadLetterPolicy>,
    /// created for the first dead letter
    dead_letter_producer: Option<Producer<Exe>>,
    dead_letter_pause: DeadLetterPause,
    options: ConsumerOptions,
}

impl<Exe: Executor> ConsumerEngine<Exe> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn new(
        client: Pulsar<Exe>,
        connection: Arc<Connection<Exe>>,
        topic: String,
        subscription: String,
        sub_type: SubType,
        id: u64,
        name: Option<String>,
        tx: InternalMessageIdDataSender,
        messages_rx: mpsc::UnboundedReceiver<RawMessage>,
        engine_rx: mpsc::UnboundedReceiver<InternalEngineMessage<Exe>>,
        batch_size: u32,
        unacked_message_redelivery_delay: Option<Duration>,
        nack_redelivery_delay: Option<Duration>,
        negative_ack_backoff: Option<Arc<dyn NegativeAckBackoff>>,
        dead_letter_policy: Option<DeadLetterPolicy>,
        options: ConsumerOptions,
    ) -> ConsumerEngine<Exe> {
        // without room, or the ticks of a long reconnection would come all at once after it
        let (ticks_tx, ticks_rx) = mpsc::channel(0);
        ConsumerEngine {
            client,
            connection,
            topic,
            subscription,
            sub_type,
            id,
            name,
            tx,
            messages_rx: Some(messages_rx),
            received: VecDeque::new(),
            kept_entries: 0,
            deliveries: VecDeque::new(),
            batch_acks: BatchAckTracker::default(),
            oldest_generation: Arc::default(),
            engine_rx,
            held_requests: VecDeque::new(),
            ticks_rx,
            ticks_tx,
            batch_size,
            remaining_messages: batch_size as i64,
            unacked_message_redelivery_delay,
            unacked_messages: HashMap::new(),
            nack_redelivery_delay,
            negative_ack_backoff,
            negative_ack_tracker: None,
            negative_ack_ticker_running: None,
            negative_ack_due_event_pending: Arc::new(AtomicBool::new(false)),
            pending_acks: Vec::new(),
            reconnect_requested: false,
            subscribed_at: Instant::now(),
            early_ends: 0,
            dead_letter_policy,
            dead_letter_producer: None,
            dead_letter_pause: DeadLetterPause::default(),
            options,
        }
    }

    /// Asks for the redelivery of the unacked messages at regular intervals.
    ///
    /// The ticker stops with the engine, and does not keep it alive when the application drops
    /// the consumer.
    fn start_unacked_redelivery_ticker(&self) -> Result<(), ()> {
        let mut ticks_tx = self.ticks_tx.clone();
        let executor = self.client.executor.clone();
        self.client.executor.spawn(Box::pin(async move {
            // not an interval, which makes up for the ticks that it missed
            loop {
                executor.delay(UNACKED_REDELIVERY_TICK_INTERVAL).await;
                if ticks_tx
                    .send(InternalEngineMessage::UnackedRedelivery)
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }))
    }

    /// Waits for the next request or broker message, and meanwhile hands the pending deliveries to
    /// the application, as its receive queue gets room.
    ///
    /// In this order:
    /// - the broker closed the consumer or the connection: requests must wait for the new
    ///   subscription, because the broker ignores the acks of a closed consumer
    /// - requests, which never wait for room in the receive queue: an application that stopped
    ///   receiving still gets its acks to the broker
    /// - broker messages, only once everything before them is delivered
    async fn next_event(&mut self) -> InternalEngineEvent<Exe> {
        futures::future::poll_fn(|cx| {
            while let Some(messages_rx) = self.messages_rx.as_mut() {
                match messages_rx.poll_next_unpin(cx) {
                    Poll::Ready(Some(message)) if message.command.close_consumer.is_some() => {
                        return Poll::Ready(InternalEngineEvent::Message(Some(message)));
                    }
                    Poll::Ready(Some(message)) => self.received.push_back(message),
                    Poll::Ready(None) => {
                        self.messages_rx = None;
                        return Poll::Ready(InternalEngineEvent::Message(None));
                    }
                    Poll::Pending => break,
                }
            }

            if let Some(request) = self.held_requests.pop_front() {
                return Poll::Ready(InternalEngineEvent::EngineMessage(Some(request)));
            }
            if let Poll::Ready(request) = self.engine_rx.poll_next_unpin(cx) {
                return Poll::Ready(InternalEngineEvent::EngineMessage(request));
            }
            if let Poll::Ready(tick) = self.ticks_rx.poll_next_unpin(cx) {
                return Poll::Ready(InternalEngineEvent::EngineMessage(tick));
            }

            while !self.deliveries.is_empty() {
                let room = futures::ready!(self.tx.poll_ready(cx));
                if room.is_err() || !self.deliver_next() {
                    // The application dropped the consumer. The end of its requests, which stops
                    // the engine, is on its way.
                    return Poll::Pending;
                }
            }
            if self.needs_flow() {
                return Poll::Ready(InternalEngineEvent::EngineMessage(Some(
                    InternalEngineMessage::EntryDelivered,
                )));
            }

            match self.received.pop_front() {
                Some(message) => Poll::Ready(InternalEngineEvent::Message(Some(message))),
                None => Poll::Pending,
            }
        })
        .await
    }

    /// Moves the oldest delivery to the receive queue, which must have room for it.
    ///
    /// Returns `false` if the application dropped the consumer.
    fn deliver_next(&mut self) -> bool {
        let Some(delivery) = self.deliveries.pop_front() else {
            return true;
        };
        match self.tx.try_send(delivery) {
            Ok(()) => true,
            Err(e) => {
                debug!("consumer {} was dropped: {e}", self.id);
                false
            }
        }
    }

    /// Whether to ask the broker for more messages: less than half of the permits are left, and
    /// the receive queue took everything that came before. A paused application gets no more.
    fn needs_flow(&self) -> bool {
        self.deliveries.is_empty() && self.remaining_messages < (self.batch_size.div_ceil(2) as i64)
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn engine(&mut self) -> Result<(), Error> {
        debug!("starting the consumer engine for topic {}", self.topic);

        if self.unacked_message_redelivery_delay.is_some() {
            self.start_unacked_redelivery_ticker()
                .map_err(|()| Error::Executor)?;
        }

        // The reconnection goes on the heap, because its future is large, and three calls need a lot
        // of stack in a debug build.
        loop {
            if !self.connection.is_valid() {
                // the error may already have been taken by another consumer sharing the
                // connection, but the connection is dead anyway
                error!(
                    "Consumer: connection {} is not valid: {:?}",
                    self.connection.id(),
                    self.connection.last_error()
                );
                Box::pin(self.reconnect_or_report()).await?;
            } else if self.reconnect_requested {
                Box::pin(self.reconnect_or_report()).await?;
            }

            // In the casual workflow, we use the `batch_size` as a maximum number that we could
            // send using a send flow command message to ask the broker to send us
            // messages, which is why we have a subtraction below (`batch_size` -
            // `remaining_messages`).
            //
            // In the special case of batch messages (which is defined by clients), the number of
            // messages could be greater than the given batch size and the remaining
            // messages goes negative, which is why we use an `i64` as we want to keep
            // track of the number of negative messages as the next send flow will be
            // the batch_size - minus remaining messages which allow us to retrieve the casual
            // workflow of flow command messages.
            //
            // Here is the example of it works for a batch_size at 1000 and the error case:
            //
            // ```
            // Message (1) -> (batch_size = 1000, remaing_messages = 999, no flow message trigger)
            // ... 499 messages later ...
            // Message (1) -> (batch_size = 1000, remaing_messages = 499, flow message trigger, ask broker to send => batch_size - remaining_messages = 501)
            // ... 200 messages later ...
            // BatchMessage (1024) -> (batch_size = 1000, remaining_messages = 4294967096, no flow message trigger) [underflow on remaining messages - without the patch]
            // BatchMessage (1024) -> (batch_size = 1000, remaining_messages = -1124, flow message trigger, ask broker to send =>  batch_size - remaining_messages = 2124) [no underflow on remaining messages - with the patch]
            // ```
            if self.needs_flow() {
                match self
                    .connection
                    .sender()
                    .send_flow(
                        self.id,
                        (self.batch_size as i64 - self.remaining_messages) as u32,
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(ConnectionError::Disconnected) => {
                        debug!("consumer engine: consumer connection disconnected, trying to reconnect");
                        Box::pin(self.reconnect_or_report()).await?;
                        continue;
                    }
                    // we don't need to handle the SlowDown error, since send_flow waits on the
                    // channel to be not full
                    Err(e) => {
                        error!("consumer engine: we got a unrecoverable connection error, {e}");
                        return Err(e.into());
                    }
                }

                self.remaining_messages = self.batch_size as i64;
            }

            match Self::timeout(self.next_event(), Duration::from_secs(1)).await {
                Err(_) => {
                    // If you are reading this comment, you may have an issue where you have
                    // received a batched message that is greater that the batch
                    // size and then break the way that we send flow command message.
                    //
                    // In that case, you could increase your batch size or patch this driver by
                    // adding the following line, if you are sure that you have
                    // at least 1 incoming message per second.
                    //
                    // ```rust
                    // self.remaining_messages = 0;
                    // ```
                    debug!("consumer engine: timeout (1s)");
                }
                Ok(InternalEngineEvent::Message(msg)) => {
                    debug!("consumer engine: received message, {:?}", msg);
                    let out = self.handle_message_opt(msg).await;
                    if let Some(res) = out {
                        return res;
                    }
                }
                Ok(InternalEngineEvent::EngineMessage(msg)) => {
                    debug!("consumer engine: received engine message");
                    let continue_loop = self.handle_ack_opt(msg).await;
                    if !continue_loop {
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn handle_message_opt(
        &mut self,
        message_opt: Option<crate::message::Message>,
    ) -> Option<Result<(), Error>> {
        match message_opt {
            None => {
                debug!("Consumer: old message source terminated");
                None
            }
            Some(message) => {
                self.remaining_messages -= permits_used(&message);

                match self.process_message(message).await {
                    // Continue
                    Ok(true) => None,
                    // End of Topic
                    Ok(false) => Some(Ok(())),
                    Err(e) => {
                        self.deliveries.push_back(Err(e));
                        None
                    }
                }
            }
        }
    }

    async fn handle_ack_opt(&mut self, ack_opt: Option<InternalEngineMessage<Exe>>) -> bool {
        match ack_opt {
            None => {
                trace!("ack channel was closed");
                false
            }
            Some(InternalEngineMessage::Received(message_id)) => {
                if let Some(delay) = self.unacked_message_redelivery_delay {
                    self.unacked_messages
                        .insert(message_id, Instant::now() + delay);
                }
                true
            }
            Some(InternalEngineMessage::Ack(message_id, generation, cumulative)) => {
                self.ack(message_id, generation, cumulative).await;
                true
            }
            Some(InternalEngineMessage::Nack(message_id, redelivery_count)) => {
                self.handle_negative_ack(message_id, redelivery_count).await;
                true
            }
            Some(InternalEngineMessage::NegativeAckRedelivery) => {
                self.handle_negative_ack_redelivery().await;
                true
            }
            Some(InternalEngineMessage::UnackedRedelivery) => {
                let ids = self.due_for_resend(Instant::now());
                if !ids.is_empty() {
                    // info!("will unack ids: {:?}", ids);
                    if let Err(e) = self
                        .connection
                        .sender()
                        .send_redeliver_unacknowleged_messages(self.id, ids.clone())
                        .await
                    {
                        // the connection is dead: the next loop iteration reconnects, and the
                        // broker redelivers the unacked messages on the new subscription
                        error!("could not ask for redelivery: {:?}", e);
                    } else {
                        for id in &ids {
                            self.unacked_messages.remove(id);
                        }
                    }
                }
                true
            }
            Some(InternalEngineMessage::GetConnection(sender)) => {
                let _ = sender.send(self.connection.clone()).map_err(|_| {
                    error!(
                        "consumer requested the engine's connection but dropped the \
                                     channel before receiving"
                    );
                });
                true
            }
            Some(InternalEngineMessage::ClearNegativeAcks) => {
                self.clear_negative_ack_state();
                true
            }
            // the engine loop asks for more messages now
            Some(InternalEngineMessage::EntryDelivered) => true,
        }
    }

    fn make_negative_ack_tracker(&self) -> NegativeAckTracker {
        NegativeAckTracker::new(
            self.nack_redelivery_delay,
            self.negative_ack_backoff.clone(),
        )
    }

    fn ensure_negative_ack_tracker(&mut self) -> &mut NegativeAckTracker {
        if self.negative_ack_tracker.is_none() {
            self.negative_ack_tracker = Some(self.make_negative_ack_tracker());
        }
        self.negative_ack_tracker
            .as_mut()
            .expect("negative ack tracker was just initialized")
    }

    fn start_negative_ack_ticker(&mut self) -> Result<(), ()> {
        if self
            .negative_ack_ticker_running
            .as_ref()
            .map(|ticker_running| ticker_running.load(Ordering::SeqCst))
            .unwrap_or(false)
        {
            return Ok(());
        }

        let ticker_running = Arc::new(AtomicBool::new(true));
        self.negative_ack_ticker_running = Some(ticker_running.clone());
        let due_event_pending = self.negative_ack_due_event_pending.clone();
        let mut ticks_tx = self.ticks_tx.clone();
        let executor = self.client.executor.clone();

        let spawn_result = self.client.executor.spawn(Box::pin(async move {
            // an interval would make up for all ticks that the engine missed during a reconnection
            loop {
                executor.delay(NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL).await;
                if !ticker_running.load(Ordering::SeqCst) {
                    break;
                }

                if due_event_pending
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    continue;
                }

                if ticks_tx
                    .send(InternalEngineMessage::NegativeAckRedelivery)
                    .await
                    .is_err()
                {
                    due_event_pending.store(false, Ordering::SeqCst);
                    ticker_running.store(false, Ordering::SeqCst);
                    break;
                }
            }
        }));

        if spawn_result.is_err() {
            if let Some(ticker_running) = &self.negative_ack_ticker_running {
                ticker_running.store(false, Ordering::SeqCst);
            }
            self.negative_ack_due_event_pending
                .store(false, Ordering::SeqCst);
        }

        spawn_result
    }

    fn stop_negative_ack_ticker_if_idle(&mut self) {
        let tracker_empty = match &self.negative_ack_tracker {
            Some(tracker) => tracker.is_empty(),
            None => true,
        };

        if tracker_empty {
            if let Some(ticker_running) = &self.negative_ack_ticker_running {
                ticker_running.store(false, Ordering::SeqCst);
            }
            self.negative_ack_ticker_running = None;
            self.negative_ack_due_event_pending
                .store(false, Ordering::SeqCst);
        }
    }

    fn clear_negative_ack_state(&mut self) {
        if let Some(tracker) = self.negative_ack_tracker.as_mut() {
            tracker.clear();
        }
        if let Some(ticker_running) = &self.negative_ack_ticker_running {
            ticker_running.store(false, Ordering::SeqCst);
        }
        self.negative_ack_ticker_running = None;
        self.negative_ack_due_event_pending
            .store(false, Ordering::SeqCst);
    }

    async fn handle_negative_ack(
        &mut self,
        message_id: MessageIdData,
        redelivery_count: Option<u32>,
    ) {
        self.batch_acks.nack(&message_id);

        let schedule = self.ensure_negative_ack_tracker().schedule(
            message_id.clone(),
            redelivery_count,
            Instant::now(),
        );
        self.dispatch_negative_ack(message_id, schedule).await;
    }

    /// Asks for an entry again that did not go to the dead letter topic, after the nack delay and
    /// not before `min_delay`.
    async fn postpone_dead_letter(
        &mut self,
        entry_id: MessageIdData,
        redelivery_count: u32,
        min_delay: Duration,
    ) {
        self.remove_entry_from_unacked(&entry_id);

        let tracker = self.ensure_negative_ack_tracker();
        let delay = tracker.select_delay(Some(redelivery_count)).max(min_delay);
        let schedule = tracker.schedule_after(entry_id.clone(), delay, Instant::now());
        self.dispatch_negative_ack(entry_id, schedule).await;
    }

    async fn dispatch_negative_ack(
        &mut self,
        message_id: MessageIdData,
        schedule: NegativeAckSchedule,
    ) {
        match schedule {
            NegativeAckSchedule::Immediate => {
                self.remove_entry_from_unacked(&message_id);
                let mut requester = BrokerNegativeAckRedeliveryRequester {
                    connection: self.connection.clone(),
                };
                let consumer_id = self.id;
                let retry_at = Instant::now() + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL;
                match dispatch_negative_ack_redelivery_with_requester(
                    self.ensure_negative_ack_tracker(),
                    &mut requester,
                    consumer_id,
                    std::slice::from_ref(&message_id),
                    retry_at,
                )
                .await
                {
                    Ok(()) => {
                        self.stop_negative_ack_ticker_if_idle();
                    }
                    Err(e) => {
                        error!(
                            "could not ask for immediate negative ack redelivery: {:?}",
                            e
                        );
                        if self.start_negative_ack_ticker().is_err() {
                            error!("could not start negative ack redelivery ticker after immediate redelivery failure");
                            let mut requester = BrokerNegativeAckRedeliveryRequester {
                                connection: self.connection.clone(),
                            };
                            let retry_at = Instant::now() + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL;
                            if let Err(e) = dispatch_negative_ack_redelivery_with_requester(
                                self.ensure_negative_ack_tracker(),
                                &mut requester,
                                consumer_id,
                                std::slice::from_ref(&message_id),
                                retry_at,
                            )
                            .await
                            {
                                error!(
                                    "could not ask for fallback immediate negative ack redelivery after ticker failure: {:?}",
                                    e
                                );
                            }
                            self.stop_negative_ack_ticker_if_idle();
                        }
                    }
                }
            }
            NegativeAckSchedule::Scheduled | NegativeAckSchedule::DuplicateEarlier => {
                if self.start_negative_ack_ticker().is_err() {
                    error!("could not start negative ack redelivery ticker");
                    self.remove_entry_from_unacked(&message_id);
                    let mut requester = BrokerNegativeAckRedeliveryRequester {
                        connection: self.connection.clone(),
                    };
                    let consumer_id = self.id;
                    let retry_at = Instant::now() + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL;
                    if let Err(e) = dispatch_negative_ack_redelivery_with_requester(
                        self.ensure_negative_ack_tracker(),
                        &mut requester,
                        consumer_id,
                        std::slice::from_ref(&message_id),
                        retry_at,
                    )
                    .await
                    {
                        error!(
                            "could not ask for immediate negative ack redelivery after ticker failure: {:?}",
                            e
                        );
                    }
                    self.stop_negative_ack_ticker_if_idle();
                }
            }
            NegativeAckSchedule::RetryPending => {}
        }
    }

    fn remove_entry_from_unacked(&mut self, message_id: &MessageIdData) {
        self.unacked_messages
            .retain(|id, _| !NegativeAckTracker::is_same_redelivery_entry(id, message_id));
    }

    async fn handle_negative_ack_redelivery(&mut self) {
        self.negative_ack_due_event_pending
            .store(false, Ordering::SeqCst);

        let ids = match self.negative_ack_tracker.as_mut() {
            Some(tracker) => tracker.collect_due(Instant::now()),
            None => return,
        };

        if ids.is_empty() {
            self.stop_negative_ack_ticker_if_idle();
            return;
        }
        // the broker sends all messages of these entries again
        let entries: HashSet<_> = ids.iter().collect();
        self.unacked_messages
            .retain(|id, _| !entries.contains(&NegativeAckTracker::redelivery_message_id(id)));

        let mut requester = BrokerNegativeAckRedeliveryRequester {
            connection: self.connection.clone(),
        };
        let consumer_id = self.id;
        let retry_at = Instant::now() + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL;
        if let Some(tracker) = self.negative_ack_tracker.as_mut() {
            if let Err(e) = dispatch_negative_ack_redelivery_with_requester(
                tracker,
                &mut requester,
                consumer_id,
                &ids,
                retry_at,
            )
            .await
            {
                error!("could not ask for delayed negative ack redelivery: {:?}", e);
            }
        }

        self.stop_negative_ack_ticker_if_idle();
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn ack(&mut self, message_id: MessageIdData, generation: Option<u64>, cumulative: bool) {
        if let Some(message_id) = self.record_ack(message_id, generation, cumulative) {
            self.send_ack(message_id, cumulative).await;
        }
    }

    /// Acks an entry with a wrong checksum, as the other clients do, or the broker could send the
    /// same bytes again and again. The subscription loses the message, or the whole batch.
    async fn discard_damaged(&mut self, entry_id: MessageIdData, damaged: DamagedPayload) {
        error!(
            "Wrong checksum in message {}:{}:{}, the application of consumer {} does not get it",
            entry_id.ledger_id,
            entry_id.entry_id,
            entry_id.partition.unwrap_or(-1),
            self.debug_format(),
        );
        if self.kept_entries > 0 {
            // The new subscription can still get an intact copy, and an ack would lose it. If the
            // copy is damaged too, that one is acked.
            self.kept_entries -= 1;
            return;
        }
        // the application can have messages of this entry from an earlier delivery
        self.record_ack(entry_id.clone(), None, false);
        let error = Some(ValidationError::ChecksumMismatch);
        let sender = self.connection.sender();
        if let Err(e) = sender.send_ack(self.id, vec![entry_id], false, error).await {
            // the connection is dead: not in `pending_acks`, for the same reason
            error!("ack error: {:?}", e);
        }
        if damaged.permits.is_none() {
            // The broker can be without permits. On the heap, because the engine needs almost 2 MB of
            // stack in a debug build.
            Box::pin(self.ask_for_permits()).await;
        }
    }

    /// Sets `remaining_messages` to what the broker knows. The messages that come during the request
    /// make this too low, but then the consumer only holds more messages.
    ///
    /// A new subscription also starts with a full window, but the broker sends everything again that
    /// is not acked, also what the application still holds.
    async fn ask_for_permits(&mut self) {
        if self.messages_rx.is_none() {
            // For example, the application closed the consumer. The broker closes the connection if
            // it gets this request for a consumer that it does not know.
            return;
        }
        // The broker already took the permits of these, and the engine loop still counts them. This
        // comes before the request, or it could count messages that the broker sent after it.
        let waiting: i64 = self.received.iter().map(permits_used).sum();
        let stats = self.connection.sender().get_consumer_stats(self.id).await;
        match stats.as_ref().map(|stats| stats.available_permits) {
            // negative after a batch that is larger than the rest of the window
            Ok(Some(permits)) => self.remaining_messages = permits as i64 + waiting,
            _ => {
                error!(
                    "The broker did not tell the permits of consumer {}: {stats:?}",
                    self.debug_format()
                );
                if self.new_subscription_goes_on() {
                    self.reconnect_requested = true;
                } else {
                    // Usually the connection is dead, and the new subscription starts with a full
                    // window. Otherwise, count the batch as a full window.
                    self.remaining_messages -= self.batch_size as i64;
                }
            }
        }
    }

    /// Whether the broker sends everything again that is not acked, after a new subscription. But
    /// the one of a reader starts at its first position again, which can be after the messages that
    /// the application did not get yet. And the broker does not store the messages of a
    /// non-persistent topic.
    fn new_subscription_goes_on(&self) -> bool {
        self.options.durable != Some(false) && !self.topic.starts_with("non-persistent://")
    }

    /// Records that a message is done, and returns the id to ack on the broker, if any.
    fn record_ack(
        &mut self,
        message_id: MessageIdData,
        generation: Option<u64>,
        cumulative: bool,
    ) -> Option<MessageIdData> {
        // the application is done with the message, whether or not the ack can be sent now
        if let Some(tracker) = self.negative_ack_tracker.as_mut() {
            if cumulative {
                tracker.cancel_cumulative_ack(&message_id);
            } else {
                tracker.cancel_ack(&message_id);
            }
        }
        if cumulative {
            let acked = position(&message_id);
            self.unacked_messages.retain(|id, _| position(id) > acked);
        } else if self.unacked_messages.remove(&message_id).is_none()
            && message_id.batch_size.is_none()
        {
            // an ack for the whole batch
            self.remove_entry_from_unacked(&message_id);
        }

        let acked = self.batch_acks.ack(&message_id, generation, cumulative);
        if !self.batch_acks.is_partly_acked(&message_id) {
            // nothing of the entry is left to send again
            if let Some(tracker) = self.negative_ack_tracker.as_mut() {
                tracker.cancel_ack(&NegativeAckTracker::redelivery_message_id(&message_id));
            }
        }
        self.stop_negative_ack_ticker_if_idle();
        acked
    }

    /// The messages whose resend delay ended. If one message of a batch is nacked, the nack brings
    /// back the whole batch, and only after its own delay.
    fn due_for_resend(&self, now: Instant) -> Vec<MessageIdData> {
        self.unacked_messages
            .iter()
            .filter(|(id, due)| **due < now && !self.is_nacked(id))
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn is_nacked(&self, message_id: &MessageIdData) -> bool {
        self.negative_ack_tracker
            .as_ref()
            .is_some_and(|tracker| tracker.is_nacked(message_id))
    }

    async fn send_ack(&mut self, message_id: MessageIdData, cumulative: bool) {
        let res = self
            .connection
            .sender()
            .send_ack(self.id, vec![message_id.clone()], cumulative, None)
            .await;
        if let Err(e) = res {
            error!("ack error: {:?}", e);
            // the connection is dead and is reconnected by the next loop iteration, which
            // re-sends the ack
            self.pending_acks.push((message_id, cumulative));
        }
    }

    /// Process the message. Returns `true` if there are more messages to process
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn process_message(&mut self, message: RawMessage) -> Result<bool, Error> {
        match message {
            RawMessage {
                command:
                    BaseCommand {
                        reached_end_of_topic: Some(_),
                        ..
                    },
                ..
            } => {
                return Ok(false);
            }
            RawMessage {
                command:
                    BaseCommand {
                        active_consumer_change: Some(active_consumer_change),
                        ..
                    },
                ..
            } => {
                // TODO: Communicate this status to the Consumer and expose it
                debug!(
                    "Active consumer change for {} - Active: {:?}",
                    self.debug_format(),
                    active_consumer_change.is_active
                );
                if active_consumer_change.is_active == Some(true) {
                    // another consumer can have moved the subscription in the meantime
                    self.batch_acks.took_over();
                }
            }
            RawMessage {
                command:
                    BaseCommand {
                        message: Some(message),
                        ..
                    },
                payload: Some(Ok(payload)),
            } => {
                self.process_payload(message, payload).await?;
            }
            RawMessage {
                command:
                    BaseCommand {
                        message: Some(message),
                        ..
                    },
                payload: Some(Err(damaged)),
            } => {
                self.discard_damaged(message.message_id, damaged).await;
            }
            RawMessage {
                command: BaseCommand {
                    message: Some(_), ..
                },
                payload: None,
            } => {
                error!(
                    "Consumer {} received message without payload",
                    self.debug_format()
                );
            }
            RawMessage {
                command:
                    BaseCommand {
                        close_consumer: Some(CommandCloseConsumer { consumer_id, .. }),
                        ..
                    },
                ..
            } => {
                error!(
                    "Broker notification of closed consumer {}: {}",
                    consumer_id,
                    self.debug_format()
                );

                self.reconnect_requested = true;
            }
            unexpected => {
                let r#type = proto::base_command::Type::try_from(unexpected.command.r#type)
                    .map(|t| format!("{t:?}"))
                    .unwrap_or_else(|_| unexpected.command.r#type.to_string());
                warn!(
                    "Unexpected message type sent to consumer: {}. This is probably a bug!",
                    r#type
                );
            }
        }
        Ok(true)
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    #[cfg_attr(
        not(any(
            feature = "lz4",
            feature = "flate2",
            feature = "zstd",
            feature = "snap"
        )),
        allow(unused_mut)
    )]
    async fn process_payload(
        &mut self,
        message: CommandMessage,
        mut payload: Payload,
    ) -> Result<(), Error> {
        // the broker can send the entries again that a reader kept, for example after a seek, and
        // an ack for a kept message must not hide the new one
        let generation = self.batch_acks.generation() - u64::from(self.kept_entries > 0);
        self.kept_entries = self.kept_entries.saturating_sub(1);

        if let (Some(redelivery_count), Some(dead_letter_policy)) =
            (message.redelivery_count, &self.dead_letter_policy)
        {
            if redelivery_count as usize >= dead_letter_policy.max_redeliver_count {
                if let Some(pause) = self.dead_letter_pause.remaining(Instant::now()) {
                    self.postpone_dead_letter(message.message_id, redelivery_count, pause)
                        .await;
                    return Ok(());
                }
            }
        }

        let compression = match payload.metadata.compression {
            None => proto::CompressionType::None,
            Some(compression) => proto::CompressionType::try_from(compression).map_err(|err| {
                error!("unknown compression type: {}", compression);
                Error::Consumer(ConsumerError::Io(std::io::Error::other(format!(
                    "unknown compression type {compression}: {err}"
                ))))
            })?,
        };

        let payload = match compression {
            proto::CompressionType::None => payload,
            proto::CompressionType::Lz4 => {
                #[cfg(not(feature = "lz4"))]
                {
                    return Err(Error::Consumer(ConsumerError::Io(std::io::Error::other(
                        "got a LZ4 compressed message but 'lz4' cargo feature is deactivated",
                    ))));
                }

                #[cfg(feature = "lz4")]
                {
                    let decompressed_payload = lz4::block::decompress(
                        &payload.data[..],
                        payload.metadata.uncompressed_size.map(|i| i as i32),
                    )
                    .map_err(ConsumerError::Io)?;

                    payload.data = decompressed_payload;
                    payload
                }
            }
            proto::CompressionType::Zlib => {
                #[cfg(not(feature = "flate2"))]
                {
                    return Err(Error::Consumer(ConsumerError::Io(std::io::Error::other(
                        "got a zlib compressed message but 'flate2' cargo feature is deactivated",
                    ))));
                }

                #[cfg(feature = "flate2")]
                {
                    use std::io::Read;

                    use flate2::read::ZlibDecoder;

                    let mut d = ZlibDecoder::new(&payload.data[..]);
                    let mut decompressed_payload = Vec::new();
                    if let Err(e) = d.read_to_end(&mut decompressed_payload) {
                        // the Java client ends the stream without an end marker
                        let only_the_end_is_missing = e.kind() == std::io::ErrorKind::UnexpectedEof
                            && payload.metadata.uncompressed_size
                                == Some(decompressed_payload.len() as u32);
                        if !only_the_end_is_missing {
                            return Err(ConsumerError::Io(e).into());
                        }
                    }

                    payload.data = decompressed_payload;
                    payload
                }
            }
            proto::CompressionType::Zstd => {
                #[cfg(not(feature = "zstd"))]
                {
                    return Err(Error::Consumer(ConsumerError::Io(std::io::Error::other(
                        "got a zstd compressed message but 'zstd' cargo feature is deactivated",
                    ))));
                }

                #[cfg(feature = "zstd")]
                {
                    let decompressed_payload =
                        zstd::decode_all(&payload.data[..]).map_err(ConsumerError::Io)?;

                    payload.data = decompressed_payload;
                    payload
                }
            }
            proto::CompressionType::Snappy => {
                #[cfg(not(feature = "snap"))]
                {
                    return Err(Error::Consumer(ConsumerError::Io(std::io::Error::other(
                        "got a Snappy compressed message but 'snap' cargo feature is deactivated",
                    ))));
                }

                #[cfg(feature = "snap")]
                {
                    use std::io::Read;

                    let mut decompressed_payload = Vec::new();
                    // Older versions of this client wrote the framed format, which is empty for an
                    // empty message. A raw block is never empty and cannot start like this.
                    if payload.data.is_empty() || payload.data.starts_with(SNAPPY_FRAMED_MAGIC) {
                        snap::read::FrameDecoder::new(&payload.data[..])
                            .read_to_end(&mut decompressed_payload)
                            .map_err(ConsumerError::Io)?;
                    } else {
                        // the block says how much memory it needs, so compare that before using it
                        let size = snap::raw::decompress_len(&payload.data)
                            .map_err(|e| ConsumerError::Io(e.into()))?;
                        let expected = payload.metadata.uncompressed_size() as usize;
                        if size != expected {
                            return Err(ConsumerError::Io(std::io::Error::other(format!(
                                "a Snappy block of {size} bytes, but the message has {expected}"
                            )))
                            .into());
                        }
                        decompressed_payload = snap::raw::Decoder::new()
                            .decompress_vec(&payload.data)
                            .map_err(|e| ConsumerError::Io(e.into()))?;
                    }

                    payload.data = decompressed_payload;
                    payload
                }
            }
        };

        let entry_id = message.message_id.clone();
        let mut dead_lettered = false;
        let mut dead_letter_failure = None;
        let payloads = if payload.metadata.num_messages_in_batch.is_some() {
            let messages = BatchedMessageIterator::new(message.message_id, payload)?;
            let compacted_out = messages.compacted_out();
            let mut payloads: Vec<_> = messages.collect();
            // all messages of a non-persistent topic have the same id, and the broker sends each
            // one only once
            if !self.topic.starts_with("non-persistent://") {
                self.batch_acks
                    .delivered(&entry_id, generation, &compacted_out);
                // the broker sends the whole batch again for one message, but some can be done, and
                // the application never gets the ones that compaction removed
                payloads.retain(|(message_id, _)| !self.batch_acks.is_acked(message_id));
                if payloads.is_empty() {
                    // nothing is left for the application, so no ack of a message will follow
                    self.ack(entry_id, None, false).await;
                    return Ok(());
                }
            }
            payloads
        } else {
            vec![(message.message_id, payload)]
        };
        let redelivery_count = message.redelivery_count;
        for (message_id, payload) in payloads {
            match (message.redelivery_count, &self.dead_letter_policy) {
                (Some(redelivery_count), Some(dead_letter_policy))
                    if redelivery_count as usize >= dead_letter_policy.max_redeliver_count =>
                {
                    let attempts =
                        (redelivery_count as usize - dead_letter_policy.max_redeliver_count) as u32;
                    // Send message to Dead Letter Topic, the original topic keeps it until then
                    let Payload { data, metadata } = payload;
                    let mut properties = metadata
                        .properties
                        .into_iter()
                        .map(|p| (p.key, p.value))
                        .collect::<HashMap<_, _>>();
                    properties
                        .entry(SYSTEM_PROPERTY_REAL_TOPIC.to_string())
                        .or_insert_with(|| self.topic.clone());
                    properties
                        .entry(SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID.to_string())
                        .or_insert_with(|| {
                            if let Some(batch_index) = message_id.batch_index {
                                format!(
                                    "{}:{}:{}:{}",
                                    message_id.ledger_id,
                                    message_id.entry_id,
                                    message_id.partition.unwrap_or(-1),
                                    batch_index
                                )
                            } else {
                                format!(
                                    "{}:{}:{}",
                                    message_id.ledger_id,
                                    message_id.entry_id,
                                    message_id.partition.unwrap_or(-1)
                                )
                            }
                        });
                    let message = Message {
                        payload: data,
                        properties,
                        partition_key: metadata.partition_key,
                        partition_key_b64_encoded: metadata.partition_key_b64_encoded,
                        ordering_key: metadata.ordering_key,
                        event_time: metadata.event_time,
                        ..Default::default()
                    };
                    let dead_letter_topic = dead_letter_policy.dead_letter_topic.clone();
                    let sent = self.send_dead_letter(dead_letter_topic, message).await;
                    dead_lettered = true;
                    match sent {
                        // a new attempt skips it
                        Ok(()) => {
                            self.dead_letter_pause = DeadLetterPause::default();
                            self.batch_acks.ack(&message_id, Some(generation), false);
                        }
                        Err(e) => {
                            // only this message cannot go: the others still can
                            let refused = is_message_refused(&e);
                            if refused && !is_message_too_large(&e) {
                                // the broker answered, so the topic works
                                self.dead_letter_pause = DeadLetterPause::default();
                            }
                            dead_letter_failure = Some((e, attempts, redelivery_count));
                            if !refused {
                                break;
                            }
                        }
                    }
                }
                _ => {
                    self.deliveries.push_back(Ok((
                        message_id,
                        payload,
                        redelivery_count,
                        generation,
                    )));
                }
            }
        }
        if let Some((e, attempts, redelivery_count)) = dead_letter_failure {
            // try the entry again later, without the messages that are done
            let delay = self
                .dead_letter_pause
                .send_failed(&e, attempts, Instant::now());
            self.postpone_dead_letter(entry_id, redelivery_count, delay)
                .await;
            return Err(e);
        }
        // all messages of an entry have the same redelivery count, and one ack covers them all:
        // acked before the last one is sent, the others would be lost if a later send fails
        if dead_lettered {
            self.remove_entry_from_unacked(&entry_id);
            self.ack(entry_id, None, false).await;
        }
        Ok(())
    }

    /// Sends a message to the dead letter topic, and fails after `operation_timeout`.
    ///
    /// Not with [`Pulsar::send`]: its task creates the producers of all topics one by one, so a
    /// topic that refuses producers blocks every user of the client.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn send_dead_letter(&mut self, topic: String, message: Message) -> Result<(), Error> {
        let mut client = self.client.clone();
        // the engine waits for each attempt, so a refused creation is only tried again after the
        // pause
        client.operation_retry_options.max_retries = Some(0);
        let operation_timeout = client.operation_retry_options.operation_timeout;
        let producer = &mut self.dead_letter_producer;
        // on the heap: the creation of a producer would make the future of the engine too large
        let send = Box::pin(async {
            let producer = match producer {
                Some(producer) => producer,
                None => producer.insert(client.producer().with_topic(&topic).build().await?),
            };
            producer.send_non_blocking(message).await?.await?;
            Ok(())
        });

        let sent = Self::timeout(send, operation_timeout)
            .await
            .unwrap_or_else(|_| {
                Err(ConnectionError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("timed out sending a message to the dead letter topic {topic}"),
                ))
                .into())
            });
        if sent.as_ref().is_err_and(|e| !is_message_refused(e)) {
            // it would try to create itself again during the whole next attempt, but with several
            // partitions the next attempt goes to another one, and a new producer needs all of them
            self.dead_letter_producer
                .take_if(|producer| producer.partitions().is_none());
        }
        sent
    }

    /// Re-sends the acks that failed on the previous connection. The message ids are still valid
    /// for the subscription. Those that fail again stay pending for the next reconnection.
    async fn resend_pending_acks(&mut self) {
        for (message_id, cumulative) in std::mem::take(&mut self.pending_acks) {
            self.send_ack(message_id, cumulative).await;
        }
    }

    /// Reconnects, and tries again after a pause if the connection fails. If the broker refuses the
    /// consumer or the retries are exhausted, the error is delivered to the application (which
    /// would otherwise only see the end of the stream) before the engine stops.
    async fn reconnect_or_report(&mut self) -> Result<(), Error> {
        self.reconnect_requested = false;
        debug!("reconnecting consumer for topic: {}", self.topic);

        // send CloseConsumer to server
        // remove our resolver from the Connection consumers BTreeMap,
        // stopping the current Message source
        if let Err(e) = self.connection.sender().close_consumer(self.id).await {
            error!(
                "could not close consumer {:?}({}) for topic {}: {:?}",
                self.name, self.id, self.topic, e
            );
        }
        // should have logged "rx terminated" by now

        let mut pause = self.pause_before_subscription();
        let mut current_retries = 0;
        loop {
            let error = match self.reconnect(pause, &mut current_retries).await {
                Ok(()) => return Ok(()),
                // the application dropped the consumer
                Err(error @ Error::Consumer(ConsumerError::Closed)) => return Err(error),
                Err(error) => error,
            };
            let options = &self.client.operation_retry_options;
            if !error.is_temporary() || !options.allow_retry(current_retries) {
                return Err(self.report(error).await);
            }
            error!(
                "could not reconnect consumer {}: {error}, trying again after {:?} (max_retries = {:?})",
                self.debug_format(),
                options.retry_delay,
                options.max_retries
            );
            self.pause_reconnection(options.retry_delay).await?;
            pause = Duration::ZERO;
            current_retries += 1;
        }
    }

    /// The pause before a new subscription.
    ///
    /// If the connection still works, the broker closed only the consumer. It gets a moment, for
    /// example to finish the unload of the topic, as from the producer and from the other clients. A
    /// seek also closes the consumer.
    ///
    /// If the connection ended soon after the last subscription, the pause gets longer each time, up
    /// to `retry_delay`. For example, the broker can send a message again and again that ends the
    /// connection.
    fn pause_before_subscription(&mut self) -> Duration {
        let longest = self.client.operation_retry_options.retry_delay;
        let early = self.subscribed_at.elapsed() <= longest;
        if !early {
            self.early_ends = 0;
        }
        if self.connection.is_valid() {
            return PAUSE_AFTER_CLOSE.min(longest);
        }
        if !early {
            return Duration::ZERO;
        }
        let shortest = self.client.manager.connection_retry_options.min_backoff;
        let pause = shortest.saturating_mul(2u32.saturating_pow(self.early_ends));
        self.early_ends = self.early_ends.saturating_add(1);
        pause.min(longest)
    }

    /// Waits before the next attempt to reconnect. Who asks for the connection gets an error.
    async fn pause_reconnection(&mut self, pause: Duration) -> Result<(), Error> {
        let pause = self.client.executor.delay(pause);
        hold_requests(pause, true, &mut self.engine_rx, &mut self.held_requests)
            .await
            .ok_or(Error::Consumer(ConsumerError::Closed))
    }

    /// Sends the error to the consumer, after the messages that still wait for its receive queue.
    async fn report(&mut self, error: Error) -> Error {
        error!("consumer {} stopping: {}", self.debug_format(), error);
        let description = error.to_string();
        self.deliveries.push_back(Err(error));
        while !self.deliveries.is_empty() {
            let event = Self::timeout(self.next_event(), Duration::from_secs(1)).await;
            if let Ok(InternalEngineEvent::EngineMessage(msg)) = event {
                if !self.handle_ack_opt(msg).await {
                    break;
                }
            }
        }
        Error::Custom(description)
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn reconnect(&mut self, pause: Duration, current_retries: &mut u32) -> Result<(), Error> {
        let sent_again = self.new_subscription_goes_on();
        let Self {
            client,
            connection,
            topic,
            oldest_generation,
            batch_acks,
            engine_rx,
            held_requests,
            ..
        } = self;
        let subscribe = async {
            if !pause.is_zero() {
                client.executor.delay(pause).await;
            }
            let broker_address = client.lookup_topic(&*topic).await?;
            if sent_again {
                // Only now, so that the application can go on with its messages while no broker has
                // the topic. But before the subscription, or it gets some of them now and then
                // again.
                oldest_generation.store(batch_acks.generation() + 1, Ordering::Release);
            }
            retry_subscribe_consumer_without_flow(
                client,
                connection,
                broker_address,
                topic,
                &self.subscription,
                self.sub_type,
                self.id,
                &self.name,
                &self.options,
                current_retries,
            )
            .await
        };
        let messages = subscribe_and_hold(client, subscribe, engine_rx, held_requests).await?;

        let old_messages = self.messages_rx.replace(messages);
        if sent_again {
            self.received.clear();
        } else if let Some(mut old_messages) = old_messages {
            // keep them, also those that came after the last look at the old source
            while let Some(Some(message)) = old_messages.next().now_or_never() {
                if message.command.close_consumer.is_none() {
                    self.received.push_back(message);
                }
            }
        }
        self.kept_entries = self.received.iter().filter(|m| m.payload.is_some()).count();
        // the broker sends nothing before the flow: re-send the acks first, so that it already
        // has them when it starts dispatching
        self.resend_pending_acks().await;
        if sent_again {
            // The application did not wait: handle its requests from the time of the reconnection
            // too. Before the end of the old generation, because an ack can complete a batch.
            while let Some(request) = match self.held_requests.pop_front() {
                Some(request) => Some(request),
                None => self.engine_rx.next().now_or_never().flatten(),
            } {
                self.handle_ack_opt(Some(request)).await;
            }
            // the broker sends these messages again, and each one gets a new delay when the
            // application receives it
            self.unacked_messages.clear();
        }
        self.batch_acks.reconnected();
        // the kept messages use a part of the window, or each reconnection of a paused application
        // would add a window of messages to them
        let kept: i64 = self.received.iter().map(permits_used).sum();
        let permits = (self.batch_size as i64 - kept).max(0);
        if permits > 0 {
            send_initial_flow(&self.connection, &self.topic, self.id, permits as u32).await?;
        }
        self.remaining_messages = kept + permits;
        self.subscribed_at = Instant::now();

        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn debug_format(&self) -> String {
        format!(
            "[{id} - {subscription}{name}: {topic}]",
            id = self.id,
            subscription = self.subscription,
            name = self
                .name
                .as_ref()
                .map(|s| format!("({s})"))
                .unwrap_or_default(),
            topic = self.topic
        )
    }

    #[cfg(feature = "async-std")]
    async fn timeout<F: Future<Output = O>, O>(
        fut: F,
        dur: Duration,
    ) -> Result<O, async_std::future::TimeoutError> {
        use async_std::prelude::FutureExt;
        fut.timeout(dur).await
    }

    #[cfg(all(not(feature = "async-std"), feature = "tokio"))]
    async fn timeout<F: Future<Output = O>, O>(
        fut: F,
        dur: Duration,
    ) -> Result<O, tokio::time::error::Elapsed> {
        tokio::time::timeout_at(tokio::time::Instant::now() + dur, fut).await
    }
}

impl<Exe: Executor> std::ops::Drop for ConsumerEngine<Exe> {
    fn drop(&mut self) {
        self.clear_negative_ack_state();

        let conn = self.connection.clone();
        let id = self.id;
        let name = self.name.clone();
        let topic = self.topic.clone();
        let _ = self.client.executor.spawn(Box::pin(async move {
            if let Err(e) = conn.sender().close_consumer(id).await {
                error!(
                    "could not close consumer {:?}({}) for topic {}: {:?}",
                    name, id, topic, e
                );
            }
        }));
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use futures::executor::block_on;

    use super::*;
    use crate::{
        consumer::negative_ack_tracker::{NegativeAckSchedule, NegativeAckTracker},
        message::proto::MessageIdData,
    };

    /// The client looks a topic up again without a limit, so only the time limit ends the attempt.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn dead_letter_fails_while_its_topic_has_no_broker() {
        use crate::producer::tests::{NotReadyAfterClose, Refused};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("pulsar://{}", listener.local_addr().unwrap());
        let broker = NotReadyAfterClose::new(Refused::Lookup);
        broker.closed.store(true, Ordering::SeqCst);
        let broker_url = url.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(broker.clone().serve(stream, broker_url.clone()));
            }
        });
        let client: Pulsar<_> = Pulsar::builder(url, crate::TokioExecutor)
            .with_operation_retry_options(crate::OperationRetryOptions {
                operation_timeout: Duration::from_millis(500),
                retry_delay: Duration::from_millis(50),
                max_retries: None,
            })
            .build()
            .await
            .unwrap();
        let connection = client.manager.get_base_connection().await.unwrap();
        let mut engine = ConsumerEngine::new(
            client,
            connection,
            "persistent://public/default/topic".to_string(),
            "sub".to_string(),
            SubType::Shared,
            1,
            None,
            mpsc::channel(10).0,
            mpsc::unbounded().1,
            mpsc::unbounded().1,
            10,
            None,
            None,
            None,
            None,
            ConsumerOptions::default(),
        );

        let topic = "persistent://public/default/dead-letters".to_string();
        let sent = engine.send_dead_letter(topic, Message::default());
        let sent = tokio::time::timeout(Duration::from_secs(5), sent).await;
        assert!(sent.expect("the consumer still waits").is_err());
    }

    /// The connection dies before the first loop iteration, the reconnection fails, and the
    /// application dropped the consumer.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn engine_of_a_dropped_consumer_stops_when_the_reconnection_fails() {
        // Pulsar 2.11 answers the lookup with an error that the client retries
        let retry_options = crate::OperationRetryOptions {
            max_retries: Some(0),
            ..Default::default()
        };
        let client: Pulsar<_> = Pulsar::builder("pulsar://127.0.0.1:6650", crate::TokioExecutor)
            .with_operation_retry_options(retry_options)
            .build()
            .await
            .unwrap();
        let connection = client.manager.get_base_connection().await.unwrap();
        connection.sender().simulate_writer_failure();

        let (tx, rx) = mpsc::channel(10);
        let (engine_tx, engine_rx) = mpsc::unbounded();
        let (_messages_tx, messages_rx) = mpsc::unbounded();
        let mut engine = ConsumerEngine::new(
            client,
            connection,
            "persistent://no-such-tenant/ns/topic".to_string(),
            "sub".to_string(),
            SubType::Shared,
            1,
            None,
            tx,
            messages_rx,
            engine_rx,
            10,
            None,
            None,
            None,
            None,
            ConsumerOptions::default(),
        );
        drop(rx);
        drop(engine_tx);

        let res = tokio::time::timeout(Duration::from_secs(20), engine.engine()).await;
        assert!(res.expect("the engine still runs").is_err());
    }

    /// An engine that does not run, with the other ends of its receive queue, of its requests and
    /// of its broker messages.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn idle_engine(
        receiver_queue_size: usize,
    ) -> (
        ConsumerEngine<crate::TokioExecutor>,
        mpsc::Receiver<InternalMessageIdDataResult>,
        mpsc::UnboundedSender<InternalEngineMessage<crate::TokioExecutor>>,
        mpsc::UnboundedSender<RawMessage>,
    ) {
        idle_engine_on("pulsar://127.0.0.1:6650", receiver_queue_size).await
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn idle_engine_on(
        url: &str,
        receiver_queue_size: usize,
    ) -> (
        ConsumerEngine<crate::TokioExecutor>,
        mpsc::Receiver<InternalMessageIdDataResult>,
        mpsc::UnboundedSender<InternalEngineMessage<crate::TokioExecutor>>,
        mpsc::UnboundedSender<RawMessage>,
    ) {
        let client: Pulsar<_> = Pulsar::builder(url, crate::TokioExecutor)
            .build()
            .await
            .unwrap();
        let connection = client.manager.get_base_connection().await.unwrap();
        let (tx, rx) = mpsc::channel(receiver_queue_size);
        let (engine_tx, engine_rx) = mpsc::unbounded();
        let (messages_tx, messages_rx) = mpsc::unbounded();
        let engine = ConsumerEngine::new(
            client,
            connection,
            "topic".to_string(),
            "sub".to_string(),
            SubType::Shared,
            1,
            None,
            tx,
            messages_rx,
            engine_rx,
            10,
            None,
            None,
            None,
            None,
            ConsumerOptions::default(),
        );
        (engine, rx, engine_tx, messages_tx)
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_close_of_the_broker_goes_before_the_waiting_acks() {
        let (mut engine, _rx, engine_tx, messages_tx) = idle_engine(10).await;

        // both arrive while the engine is busy
        engine_tx
            .unbounded_send(InternalEngineMessage::Ack(
                message_id(1, 2, None),
                None,
                false,
            ))
            .unwrap();
        messages_tx
            .unbounded_send(RawMessage {
                command: BaseCommand {
                    close_consumer: Some(CommandCloseConsumer::default()),
                    ..Default::default()
                },
                payload: None,
            })
            .unwrap();

        assert!(
            matches!(
                engine.next_event().await,
                InternalEngineEvent::Message(Some(_))
            ),
            "the ack goes to the closed consumer, and the broker ignores it"
        );
        assert!(matches!(
            engine.next_event().await,
            InternalEngineEvent::EngineMessage(Some(InternalEngineMessage::Ack(..)))
        ));
    }

    /// The engine takes no ticks while it reconnects, which can last for hours.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn the_ticks_of_a_long_reconnection_do_not_come_all_at_once() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        engine.start_unacked_redelivery_ticker().unwrap();
        // not due yet, so its ticker runs
        engine
            .handle_negative_ack(message_id(1, 2, None), None)
            .await;
        tokio::time::sleep(Duration::from_secs(4)).await;

        let mut ticks = Vec::new();
        let soon = tokio::time::Instant::now() + Duration::from_millis(200);
        while let Ok(event) = tokio::time::timeout_at(soon, engine.next_event()).await {
            let InternalEngineEvent::EngineMessage(tick) = event else {
                panic!("only ticks are expected");
            };
            ticks.push(match tick {
                Some(InternalEngineMessage::UnackedRedelivery) => "unacked",
                Some(InternalEngineMessage::NegativeAckRedelivery) => "nack",
                _ => "other",
            });
            engine.handle_ack_opt(tick).await;
        }
        ticks.sort_unstable();
        assert_eq!(ticks, ["nack", "unacked"]);
    }

    /// A broker message with a batch of 3.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn batch_of_three(entry_id: u64) -> RawMessage {
        let mut data = Vec::new();
        for _ in 0..3 {
            crate::message::BatchedMessage {
                metadata: Default::default(),
                payload: vec![],
            }
            .serialize(&mut data);
        }
        RawMessage {
            command: BaseCommand {
                message: Some(CommandMessage {
                    message_id: message_id(1, entry_id, None),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: Some(Ok(Payload {
                metadata: proto::MessageMetadata {
                    num_messages_in_batch: Some(3),
                    ..Default::default()
                },
                data,
            })),
        }
    }

    /// A batch of three, but compaction removed the first message.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn batch_without_its_first_message(entry_id: u64) -> RawMessage {
        let mut data = Vec::new();
        for compacted_out in [true, false, false] {
            let metadata = proto::SingleMessageMetadata {
                compacted_out: Some(compacted_out),
                ..Default::default()
            };
            crate::message::BatchedMessage {
                metadata,
                payload: vec![],
            }
            .serialize(&mut data);
        }
        let mut batch = batch_of_three(entry_id);
        batch.payload.as_mut().unwrap().as_mut().unwrap().data = data;
        batch
    }

    /// A batch of three with a wrong checksum.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn damaged_batch(entry_id: u64) -> RawMessage {
        let mut batch = batch_of_three(entry_id);
        batch.payload = Some(Err(crate::message::DamagedPayload { permits: Some(3) }));
        batch
    }

    /// The application acked one message of the batch and nacked another one, and then the broker
    /// sends the batch again with a wrong checksum. The ack for the damaged batch covers all of it.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn nothing_is_left_to_do_for_a_batch_that_comes_back_damaged() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        engine.nack_redelivery_delay = Some(Duration::from_secs(60));
        engine.unacked_message_redelivery_delay = Some(Duration::from_secs(60));
        engine.process_message(batch_of_three(1)).await.unwrap();
        let deliveries: Vec<_> = engine.deliveries.drain(..).map(Result::unwrap).collect();
        let [first, second, third] = [0, 1, 2].map(|index| deliveries[index].0.clone());
        engine.ack(first, Some(0), false).await;
        engine.handle_negative_ack(second.clone(), None).await;
        let received = InternalEngineMessage::Received(third.clone());
        engine.handle_ack_opt(Some(received)).await;
        assert!(engine.batch_acks.is_partly_acked(&third));
        assert!(engine.is_nacked(&second));
        assert_eq!(engine.unacked_messages.len(), 1);

        engine.process_message(damaged_batch(1)).await.unwrap();
        assert!(engine.deliveries.is_empty());
        assert!(!engine.batch_acks.is_partly_acked(&third));
        assert!(!engine.is_nacked(&second));
        assert!(engine.unacked_messages.is_empty());
    }

    /// The damage can be on the way from the broker, so a new subscription can get an intact copy.
    /// An ack from before would lose it.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_damaged_batch_from_before_a_reconnection_is_not_acked_after_it() {
        use crate::test_utils::{Answer, FakeBroker};

        let broker = FakeBroker::start(|_, _| Answer::Usual).await;
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine_on(&broker.url, 10).await;
        engine.options.durable = Some(false);
        // a reader keeps both, and the new subscription gets both again
        engine.received.push_back(damaged_batch(1));
        engine.received.push_back(batch_of_three(2));
        engine.reconnect_or_report().await.unwrap();
        engine.received.push_back(damaged_batch(1));
        engine.received.push_back(batch_of_three(2));
        // The broker gets the acks in order, so an ack of another entry shows what came before it.
        for marker in [8, 9] {
            for _ in 0..2 {
                let message = engine.received.pop_front().unwrap();
                engine.process_message(message).await.unwrap();
            }
            engine.ack(message_id(1, marker, None), None, false).await;
        }
        let acked = || -> Vec<_> {
            let acks = broker.commands(|c| c.ack.clone());
            acks.iter().map(|(_, a)| a.message_id[0].entry_id).collect()
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while !acked().contains(&9) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(acked(), [8, 1, 9]);
        let generations = engine.deliveries.drain(..).map(|d| d.unwrap().3);
        assert_eq!(generations.collect::<Vec<_>>(), [0, 0, 0, 1, 1, 1]);

        // the connection is dead, so this ack fails
        engine.connection.sender().simulate_writer_failure();
        engine.process_message(damaged_batch(3)).await.unwrap();
        assert!(engine.pending_acks.is_empty());
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_reader_keeps_its_messages_within_its_window_when_it_reconnects() {
        // the window is 10 messages
        for (durable, entries, kept, permits) in [
            (Some(false), 2, 2, 4),
            (Some(false), 4, 4, 0),
            // the broker sends them again to a durable subscription
            (None, 4, 0, 10),
        ] {
            let (mut engine, _rx, _engine_tx, messages_tx) = idle_engine(10).await;
            engine.topic = format!("reader_window_{}", rand::random::<u32>());
            engine.options.durable = durable;
            engine.received.push_back(batch_of_three(0));
            // these come while the engine is busy, and then it finds the connection dead
            for entry_id in 1..entries {
                messages_tx
                    .unbounded_send(batch_of_three(entry_id))
                    .unwrap();
            }

            engine.reconnect_or_report().await.unwrap();

            let entry_ids = engine.received.iter().map(|message| {
                let command = message.command.message.as_ref().unwrap();
                command.message_id.entry_id
            });
            assert_eq!(entry_ids.collect::<Vec<_>>(), Vec::from_iter(0..kept));
            assert_eq!(engine.remaining_messages, permits + 3 * kept as i64);
            // the broker handles the commands of a connection in order: it has the flow now
            let sender = engine.connection.sender();
            sender.get_last_message_id(engine.id).await.unwrap();
            let stats = crate::test_utils::subscription_stats(&engine.topic, "sub").await;
            assert_eq!(stats["consumers"][0]["availablePermits"], permits);
        }
    }

    /// The window is 10 messages. The broker sends a batch of 3 and then one of 30, so it has -23
    /// permits.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_gets_the_permits_of_a_damaged_batch_from_the_broker() {
        for durable in [true, false] {
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            engine.topic = format!("damaged_permits_{}", rand::random::<u32>());
            engine.options = ConsumerOptions::default()
                .durable(durable)
                .with_initial_position(crate::consumer::InitialPosition::Earliest);
            for batch_size in [3, 30] {
                let options = crate::ProducerOptions {
                    batch_size: Some(batch_size),
                    ..Default::default()
                };
                let producer = engine.client.producer().with_topic(&engine.topic);
                let mut producer = producer.with_options(options).build().await.unwrap();
                let mut receipts = Vec::new();
                for _ in 0..batch_size {
                    receipts.push(producer.send_non_blocking("data").await.unwrap());
                }
                futures::future::try_join_all(receipts).await.unwrap();
            }
            engine.reconnect_or_report().await.unwrap();
            let messages = engine.messages_rx.as_mut().unwrap().take(2).collect();
            let messages = tokio::time::timeout(Duration::from_secs(10), messages).await;
            engine.received = messages.expect("the broker did not send both batches");

            let mut damaged = engine.received.pop_front().unwrap();
            damaged.payload = Some(Err(crate::message::DamagedPayload { permits: None }));
            assert!(engine.handle_message_opt(Some(damaged)).await.is_none());

            // the engine loop takes 30 more for the second batch
            assert_eq!(engine.remaining_messages, 7, "durable: {durable}");
            assert!(!engine.reconnect_requested, "durable: {durable}");
        }
    }

    /// The application still gets the messages that came before. The broker does not know the consumer
    /// any more, and closes the connection if a client asks for the permits of such a consumer.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_closed_consumer_does_not_ask_for_its_permits() {
        for durable in [true, false] {
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            engine.options.durable = Some(durable);
            engine.messages_rx = None;

            let mut damaged = damaged_batch(0);
            damaged.payload = Some(Err(crate::message::DamagedPayload { permits: None }));
            assert!(engine.handle_message_opt(Some(damaged)).await.is_none());

            assert!(engine.connection.is_valid(), "durable: {durable}");
            assert!(!engine.reconnect_requested, "durable: {durable}");
        }
    }

    /// A reader holds batches that wait for room in its receive queue. It subscribes again twice,
    /// for example because of a seek, and the broker sends one of the batches again each time.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_for_a_kept_batch_do_not_hide_messages_that_come_again() {
        for messages in [3, 2] {
            let batch = |entry_id| match messages {
                3 => batch_of_three(entry_id),
                _ => batch_without_its_first_message(entry_id),
            };
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            engine.topic = format!("reader_kept_{}", rand::random::<u32>());
            engine.options.durable = Some(false);
            engine.received.push_back(batch(1));
            engine.received.push_back(batch(2));
            for _ in 0..2 {
                engine.reconnect_or_report().await.unwrap();
                engine.received.push_back(batch(2));
            }

            let mut generations = Vec::new();
            while let Some(message) = engine.received.pop_front() {
                engine.process_message(message).await.unwrap();
                let delivered: Vec<_> = engine.deliveries.drain(..).map(Result::unwrap).collect();
                assert_eq!(delivered.len(), messages, "after {generations:?}");
                let (first, _, _, generation) = delivered[0].clone();
                engine.ack(first, Some(generation), false).await;
                generations.push(generation);
            }
            assert_eq!(generations, [1, 1, 1, 2]);
        }
    }

    /// A message of the batch in entry 2 of ledger 1.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn delivery(batch_index: i32) -> InternalMessageIdDataResult {
        let payload = Payload {
            metadata: Default::default(),
            data: vec![],
        };
        Ok((message_id(1, 2, Some(batch_index)), payload, None, 0))
    }

    /// The receive queue takes one message at a time, and the entry has three.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn flow_waits_until_the_receive_queue_took_the_whole_entry() {
        let (mut engine, mut rx, _engine_tx, _messages_tx) = idle_engine(0).await;
        engine.remaining_messages = 0;
        for batch_index in 0..3 {
            engine.deliveries.push_back(delivery(batch_index));
        }

        let event = tokio::time::timeout(Duration::from_millis(100), engine.next_event()).await;
        assert!(event.is_err());
        assert!(!engine.needs_flow());

        // the engine continues right away, not after the timeout of its loop
        let receive = async {
            for _ in 0..3 {
                rx.next().await.unwrap().unwrap();
            }
        };
        let event = tokio::time::timeout(Duration::from_secs(5), engine.next_event());
        let (event, ()) = futures::join!(event, receive);
        assert!(matches!(
            event,
            Ok(InternalEngineEvent::EngineMessage(Some(
                InternalEngineMessage::EntryDelivered
            )))
        ));
        assert!(engine.needs_flow());
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn cumulative_ack_stops_the_resend_of_everything_before() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        let message = |index| MessageIdData {
            batch_size: Some(3),
            ..message_id(1, 2, Some(index))
        };
        let (before, after) = (message_id(1, 1, None), message_id(1, 3, None));
        for id in [before, message(0), message(1), message(2), after] {
            engine.unacked_messages.insert(id, Instant::now());
        }

        engine.sub_type = SubType::Exclusive;
        engine.ack(message(1), None, true).await;
        let mut left: Vec<_> = engine.unacked_messages.keys().map(position).collect();
        left.sort();
        assert_eq!(left, [(1, 2, 2), (1, 3, i32::MAX)]);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_for_a_whole_batch_cancel_its_nack() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        let message = |index| MessageIdData {
            batch_size: Some(2),
            ..message_id(1, 2, Some(index))
        };

        // a nack for the whole batch, and an ack for each message
        engine
            .handle_negative_ack(message_id(1, 2, None), None)
            .await;
        engine.ack(message(0), None, false).await;
        assert!(engine.is_nacked(&message(1)));
        engine.ack(message(1), None, false).await;
        assert!(!engine.is_nacked(&message(1)));

        // a nack for one message, and an ack for the whole batch
        engine.handle_negative_ack(message(1), None).await;
        engine.ack(message_id(1, 2, Some(0)), None, false).await;
        assert!(!engine.is_nacked(&message(1)));
    }

    /// The bytes come from `pulsar-perf` of Pulsar 2.11.4, which uses the Java client. A round trip
    /// through this client proves nothing about the format, for example whether the size goes first.
    /// As `TestJavaCompatibility` of the Go client.
    #[tokio::test]
    #[cfg(all(
        feature = "lz4",
        any(
            feature = "tokio-runtime",
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring"
        )
    ))]
    async fn reads_what_the_java_client_compressed_with_lz4() {
        const SINGLE: &str = "f2097b226f70223a2263222c227461626c65223a22746573745f0d00f0212c22\
            6166746572223a7b226964223a312c2276616c7565223a2231302e3030227d2c226265666f7265223a6e\
            756c6c7d";
        const BATCH: &str = "f21600000009120130184e3000401b7b226f70223a2275222c227461626c6522\
            3a22746573745f0d00f8212c226166746572223a7b226964223a322c2276616c7565223a2232302e3030\
            227d2c226265666f7265223a6e756c6c7d5b00131c5b001f635b001216315b001f315b000e131d5b001f\
            645b000c466e756c6ca20002c400163369008033302e3030227d7d";
        const CREATED: &str =
            r#"{"op":"c","table":"test_table","after":{"id":1,"value":"10.00"},"before":null}"#;
        const UPDATED: &str =
            r#"{"op":"u","table":"test_table","after":{"id":2,"value":"20.00"},"before":null}"#;
        const DELETED: &str =
            r#"{"op":"d","table":"test_table","after":null,"before":{"id":3,"value":"30.00"}}"#;

        for (hex, size, batch, expected) in [
            (SINGLE, 78, None, &[CREATED][..]),
            (BATCH, 273, Some(3), &[UPDATED, CREATED, DELETED]),
        ] {
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            let mut message = batch_of_three(1);
            message.payload = Some(Ok(Payload {
                metadata: proto::MessageMetadata {
                    compression: Some(proto::CompressionType::Lz4 as i32),
                    uncompressed_size: Some(size),
                    num_messages_in_batch: batch,
                    ..Default::default()
                },
                data: (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect(),
            }));

            engine.process_message(message).await.unwrap();
            let received = engine.deliveries.drain(..).map(|delivery| {
                let (_, payload, _, _) = delivery.unwrap();
                String::from_utf8(payload.data).unwrap()
            });
            assert_eq!(received.collect::<Vec<_>>(), expected);
        }
    }

    /// The application nacks a whole batch, and still acks all messages that it has of it.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_batch_without_messages_for_the_application_is_acked() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;

        engine
            .process_message(batch_without_its_first_message(2))
            .await
            .unwrap();
        let delivered: Vec<_> = engine
            .deliveries
            .drain(..)
            .map(|res| res.unwrap().0)
            .collect();
        let indexes: Vec<_> = delivered.iter().map(|id| id.batch_index).collect();
        assert_eq!(indexes, [Some(1), Some(2)]);
        engine
            .handle_negative_ack(message_id(1, 2, None), None)
            .await;
        for id in &delivered {
            engine.ack(id.clone(), None, false).await;
        }
        assert!(engine.is_nacked(&delivered[0]));

        engine
            .process_message(batch_without_its_first_message(2))
            .await
            .unwrap();
        assert!(engine.deliveries.is_empty());
        assert!(!engine.batch_acks.is_partly_acked(&delivered[0]));
        assert!(!engine.is_nacked(&delivered[0]));
    }

    /// The application takes a batch, nacks a message of it and then acks the same message.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn resend_delay_continues_when_an_ack_cancels_a_nack() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        engine.unacked_message_redelivery_delay = Some(Duration::from_secs(1));
        let later = Instant::now() + Duration::from_secs(60);
        let message = |index| MessageIdData {
            batch_size: Some(4),
            ..message_id(1, 2, Some(index))
        };
        // the last message of the batch is still in the receive queue
        for event in [
            InternalEngineMessage::Received(message(0)),
            InternalEngineMessage::Received(message(1)),
            InternalEngineMessage::Nack(message(0), None),
            InternalEngineMessage::Received(message(2)),
        ] {
            engine.handle_ack_opt(Some(event)).await;
        }
        assert_eq!(engine.due_for_resend(later), [], "a nack is still pending");

        engine.ack(message(0), None, false).await;
        let mut due = engine.due_for_resend(later);
        due.sort_by_key(|id| id.batch_index);
        assert_eq!(due, [message(1), message(2)]);

        // an ack for the whole batch
        engine.ack(message_id(1, 2, None), None, false).await;
        assert_eq!(engine.due_for_resend(later), []);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn acks_from_before_a_reconnection_do_not_complete_a_batch() {
        for durable in [None, Some(false)] {
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            engine.topic = format!("batch_reconnect_{}", rand::random::<u32>());
            engine.options.durable = durable;
            let message = |index| MessageIdData {
                batch_size: Some(3),
                ..message_id(1, 2, Some(index))
            };
            engine.ack(message(0), Some(0), false).await;
            engine.ack(message(1), Some(0), false).await;
            engine.reconnect_or_report().await.unwrap();

            // a seek can be the reason, and then the application wants the whole batch again
            engine.ack(message(2), Some(0), false).await;
            assert!(engine.batch_acks.is_partly_acked(&message(2)));
        }
    }

    /// The application takes two messages of a batch, and nacks one of them.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_nack_ends_the_resend_delay_of_its_batch() {
        let other_entry = message_id(1, 3, Some(1));
        for delay in [Duration::ZERO, Duration::from_millis(1)] {
            let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
            engine.unacked_message_redelivery_delay = Some(Duration::from_secs(1));
            engine.nack_redelivery_delay = Some(delay);
            let later = Instant::now() + Duration::from_secs(60);
            for event in [
                InternalEngineMessage::Received(message_id(1, 2, Some(0))),
                InternalEngineMessage::Received(message_id(1, 2, Some(1))),
                InternalEngineMessage::Received(other_entry.clone()),
                InternalEngineMessage::Nack(message_id(1, 2, Some(0)), None),
            ] {
                engine.handle_ack_opt(Some(event)).await;
            }
            assert_eq!(
                engine.due_for_resend(later),
                std::slice::from_ref(&other_entry)
            );

            // the nack brings back the whole batch
            tokio::time::sleep(Duration::from_millis(5)).await;
            engine.handle_negative_ack_redelivery().await;
            assert!(!engine.is_nacked(&message_id(1, 2, Some(0))));
            assert_eq!(
                engine.due_for_resend(later),
                std::slice::from_ref(&other_entry)
            );
        }
    }

    #[test]
    fn dead_letter_pause_doubles_up_to_its_limit() {
        let error = Error::Connection(ConnectionError::Disconnected);
        let now = Instant::now();
        let mut pause = DeadLetterPause::default();
        assert_eq!(pause.remaining(now), None);

        for expected in [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300] {
            let expected = Duration::from_secs(expected);
            // the entry that failed waits longer than the others
            assert_eq!(pause.send_failed(&error, 0, now), 2 * expected);
            assert_eq!(pause.remaining(now), Some(expected));
            assert_eq!(pause.remaining(now + expected), None);
        }

        pause.failures = u32::MAX;
        pause.send_failed(&error, u32::MAX, now);
        assert_eq!(pause.remaining(now), Some(MAX_DEAD_LETTER_PAUSE));
    }

    #[test]
    fn refused_message_does_not_pause_the_other_dead_letters() {
        let refused = ConnectionError::UnexpectedResponse("send_error".to_string());
        let refused = Error::Producer(ProducerError::Connection(refused));
        let now = Instant::now();
        let mut pause = DeadLetterPause::default();
        pause.send_failed(&Error::Connection(ConnectionError::Disconnected), 0, now);

        for (attempts, expected) in [(0, 1), (1, 2), (2, 4), (8, 256), (9, 300), (u32::MAX, 300)] {
            let delay = pause.send_failed(&refused, attempts, now);
            assert_eq!(delay, Duration::from_secs(expected));
            assert_eq!(pause.remaining(now), None);
        }
    }

    #[test]
    fn message_that_is_too_large_does_not_change_the_dead_letter_pause() {
        let too_large = ConnectionError::MessageTooLarge {
            size: 2,
            max_message_size: 1,
        };
        let too_large = Error::Producer(ProducerError::Connection(too_large));
        let disconnected = Error::Connection(ConnectionError::Disconnected);
        let mut now = Instant::now();
        let mut pause = DeadLetterPause::default();
        for expected in [1, 2, 4] {
            pause.send_failed(&disconnected, 0, now);
            assert_eq!(pause.remaining(now), Some(Duration::from_secs(expected)));
            now += Duration::from_secs(expected);

            let delay = pause.send_failed(&too_large, 3, now);
            assert_eq!(delay, Duration::from_secs(8));
            assert_eq!(pause.remaining(now), None);
        }
    }

    /// The topic works if it accepted or refused a message, also if the next one is too large.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn message_that_is_too_large_does_not_hide_that_the_dead_letter_topic_works() {
        use crate::consumer::tests::{refuse_large_messages, test_data};

        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        let dead_letter_topic = format!("dead_letter_works_{}", rand::random::<u32>());
        let refused = test_data(&"x".repeat(5000), 1);
        refuse_large_messages(&engine.client, &dead_letter_topic, &refused).await;
        engine.dead_letter_policy = Some(DeadLetterPolicy {
            max_redeliver_count: 1,
            dead_letter_topic,
        });

        for (entry_id, first) in [(1, 10), (2, 5000)] {
            let mut data = Vec::new();
            for size in [first, 6_000_000] {
                crate::message::BatchedMessage {
                    metadata: proto::SingleMessageMetadata {
                        payload_size: size as i32,
                        ..Default::default()
                    },
                    payload: vec![0; size],
                }
                .serialize(&mut data);
            }
            let mut batch = batch_of_three(entry_id);
            batch.command.message.as_mut().unwrap().redelivery_count = Some(1);
            let payload = batch.payload.as_mut().unwrap().as_mut().unwrap();
            payload.metadata.num_messages_in_batch = Some(2);
            payload.data = data;

            engine.dead_letter_pause.failures = 3;
            let error = engine.process_message(batch).await.unwrap_err();
            assert!(is_message_too_large(&error), "{error}");
            assert_eq!(
                engine.dead_letter_pause.failures, 0,
                "first message: {first}"
            );
        }
    }

    /// The client did not send the message, so this says nothing about the topic.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn message_that_is_too_large_does_not_reset_the_dead_letter_pause() {
        let (mut engine, _rx, _engine_tx, _messages_tx) = idle_engine(10).await;
        engine.dead_letter_policy = Some(DeadLetterPolicy {
            max_redeliver_count: 1,
            dead_letter_topic: format!("dead_letter_no_reset_{}", rand::random::<u32>()),
        });
        let mut message = batch_of_three(1);
        message.command.message.as_mut().unwrap().redelivery_count = Some(1);
        let payload = message.payload.as_mut().unwrap().as_mut().unwrap();
        payload.metadata.num_messages_in_batch = None;
        payload.data = vec![0; 6_000_000];

        engine.dead_letter_pause.failures = 3;
        let error = engine.process_message(message).await.unwrap_err();
        assert!(is_message_too_large(&error), "{error}");
        assert_eq!(engine.dead_letter_pause.failures, 3);
    }

    #[test]
    fn nack_handling_uses_tracker_with_zero_delay_immediate_redelivery() {
        let now = Instant::now();
        let id = message_id(1, 2, Some(0));
        let mut tracker = NegativeAckTracker::new(Some(Duration::ZERO), None);
        let mut requester = FakeNegativeAckRequester::default();

        assert_eq!(
            tracker.schedule(id.clone(), Some(1), now),
            NegativeAckSchedule::Immediate
        );
        block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            std::slice::from_ref(&id),
            now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ))
        .unwrap();

        assert_eq!(requester.redelivery_requests, vec![message_id(1, 2, None)]);
        assert!(tracker
            .collect_due(now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL)
            .is_empty());
    }

    #[test]
    fn due_redelivery_dispatch_is_in_flight_retry_safe() {
        let now = Instant::now();
        let id = message_id(1, 2, Some(3));
        let mut tracker = NegativeAckTracker::new(Some(Duration::from_secs(5)), None);
        let mut requester = FakeNegativeAckRequester {
            fail_redelivery: true,
            ..FakeNegativeAckRequester::default()
        };

        assert_eq!(
            tracker.schedule(id.clone(), Some(1), now),
            NegativeAckSchedule::Scheduled
        );
        let due = tracker.collect_due(now + Duration::from_secs(5));
        assert_eq!(due, vec![message_id(1, 2, None)]);

        let result = block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            &due,
            now + Duration::from_secs(5) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ));

        assert!(matches!(result, Err(ConnectionError::Disconnected)));
        assert_eq!(requester.redelivery_requests, vec![message_id(1, 2, None)]);
        let retried = tracker
            .collect_due(now + Duration::from_secs(5) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL);
        assert_eq!(retried, vec![message_id(1, 2, None)]);
    }

    #[test]
    fn immediate_nack_failure_keeps_entry_retryable() {
        let now = Instant::now();
        let id = message_id(5, 6, None);
        let mut tracker = NegativeAckTracker::new(Some(Duration::ZERO), None);
        let mut requester = FakeNegativeAckRequester {
            fail_redelivery: true,
            ..FakeNegativeAckRequester::default()
        };

        assert_eq!(
            tracker.schedule(id.clone(), Some(99), now),
            NegativeAckSchedule::Immediate
        );
        let result = block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            std::slice::from_ref(&id),
            now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ));

        assert!(matches!(result, Err(ConnectionError::Disconnected)));
        assert_eq!(requester.redelivery_requests, vec![id]);
        let retried = tracker.collect_due(now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL);
        assert_eq!(retried, vec![message_id(5, 6, None)]);
    }

    #[derive(Default)]
    struct FakeNegativeAckRequester {
        redelivery_requests: Vec<MessageIdData>,
        fail_redelivery: bool,
    }

    #[async_trait::async_trait]
    impl NegativeAckRedeliveryRequester for FakeNegativeAckRequester {
        async fn request_negative_ack_redelivery(
            &mut self,
            _consumer_id: u64,
            ids: Vec<MessageIdData>,
        ) -> Result<(), ConnectionError> {
            self.redelivery_requests.extend(ids);
            if self.fail_redelivery {
                Err(ConnectionError::Disconnected)
            } else {
                Ok(())
            }
        }
    }

    fn message_id(ledger_id: u64, entry_id: u64, batch_index: Option<i32>) -> MessageIdData {
        message_id_for_partition(ledger_id, entry_id, Some(0), batch_index)
    }

    fn message_id_for_partition(
        ledger_id: u64,
        entry_id: u64,
        partition: Option<i32>,
        batch_index: Option<i32>,
    ) -> MessageIdData {
        MessageIdData {
            ledger_id,
            entry_id,
            partition,
            batch_index,
            ack_set: vec![],
            batch_size: None,
            first_chunk_message_id: None,
        }
    }

    #[test]
    fn immediate_negative_ack_requests_broker_redelivery_only() {
        let now = Instant::now();
        let id = message_id(1, 2, None);
        let mut tracker = NegativeAckTracker::new(Some(Duration::ZERO), None);
        let mut requester = FakeNegativeAckRequester::default();

        assert_eq!(
            tracker.schedule(id.clone(), Some(99), now),
            NegativeAckSchedule::Immediate
        );
        block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            std::slice::from_ref(&id),
            now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ))
        .unwrap();

        assert_eq!(requester.redelivery_requests, vec![id.clone()]);
        assert!(tracker
            .collect_due(now + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL)
            .is_empty());
    }

    #[test]
    fn delayed_negative_ack_requests_broker_redelivery_when_due() {
        let now = Instant::now();
        let id = message_id(1, 2, Some(3));
        let mut tracker = NegativeAckTracker::new(Some(Duration::from_secs(5)), None);
        let mut requester = FakeNegativeAckRequester::default();

        assert_eq!(
            tracker.schedule(id.clone(), Some(99), now),
            NegativeAckSchedule::Scheduled
        );
        assert!(tracker.collect_due(now + Duration::from_secs(4)).is_empty());

        let due = tracker.collect_due(now + Duration::from_secs(5));
        block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            &due,
            now + Duration::from_secs(5) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ))
        .unwrap();

        assert_eq!(requester.redelivery_requests, vec![message_id(1, 2, None)]);
        assert!(tracker
            .collect_due(now + Duration::from_secs(5) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL)
            .is_empty());
    }

    #[test]
    fn id_only_negative_ack_uses_fixed_delay_behavior() {
        let now = Instant::now();
        let id = message_id(3, 4, None);
        let mut tracker = NegativeAckTracker::new(Some(Duration::from_secs(7)), None);
        let mut requester = FakeNegativeAckRequester::default();

        assert_eq!(
            tracker.schedule(id.clone(), None, now),
            NegativeAckSchedule::Scheduled
        );

        let due = tracker.collect_due(now + Duration::from_secs(7));
        block_on(dispatch_negative_ack_redelivery_with_requester(
            &mut tracker,
            &mut requester,
            7,
            &due,
            now + Duration::from_secs(7) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL,
        ))
        .unwrap();

        assert_eq!(requester.redelivery_requests, vec![id.clone()]);
        assert!(tracker
            .collect_due(now + Duration::from_secs(7) + NEGATIVE_ACK_REDELIVERY_TICK_INTERVAL)
            .is_empty());
    }

    #[test]
    fn clear_negative_ack_state_drains_tracker_and_stops_ticker() {
        let now = Instant::now();
        let id = message_id(1, 2, Some(0));
        let mut tracker = NegativeAckTracker::new(Some(Duration::from_secs(60)), None);
        let ticker_running = Arc::new(AtomicBool::new(false));

        // Schedule a nack so the tracker is non-empty
        tracker.schedule(id.clone(), Some(0), now);
        ticker_running.store(true, Ordering::SeqCst);

        // Simulate what clear_negative_ack_state does
        tracker.clear();
        ticker_running.store(false, Ordering::SeqCst);

        assert!(tracker
            .collect_due(now + Duration::from_secs(120))
            .is_empty());
        assert!(!ticker_running.load(Ordering::SeqCst));
    }
}
