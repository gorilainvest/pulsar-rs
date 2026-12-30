//! low level structures used to send and process raw messages
use std::{convert::TryFrom, io::Cursor};

use bytes::{Buf, BufMut, BytesMut};
use nom::{
    bytes::streaming::take,
    combinator::{map_res, verify},
    number::streaming::{be_u16, be_u32},
    IResult,
};
use prost::{
    self,
    encoding::{
        decode_key, decode_varint, encode_key, encode_varint, skip_field, DecodeContext, WireType,
    },
    Message as ImplProtobuf,
};

use self::proto::*;
pub use self::proto::{BaseCommand, MessageMetadata as Metadata};
use crate::{connection::RequestKey, error::ConnectionError};

pub(crate) const CRC_CASTAGNOLI: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);

/// The number before the checksum of a payload. A payload without a checksum does not have it.
const CHECKSUM_MAGIC: u16 = 0x0e01;

/// Pulsar binary message
///
/// this structure holds any command sent to pulsar, like looking up a topic or
/// subscribing on a topic
#[derive(Debug, Clone)]
pub struct Message {
    /// Basic pulsar command, as defined in Pulsar's protobuf file
    pub command: BaseCommand,
    /// payload for topic messages
    pub payload: Option<Result<Payload, DamagedPayload>>,
}

impl Message {
    /// returns the message's RequestKey if present
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn request_key(&self) -> Option<RequestKey> {
        match &self.command {
            BaseCommand {
                subscribe: Some(CommandSubscribe { request_id, .. }),
                ..
            }
            | BaseCommand {
                partition_metadata: Some(CommandPartitionedTopicMetadata { request_id, .. }),
                ..
            }
            | BaseCommand {
                partition_metadata_response:
                    Some(CommandPartitionedTopicMetadataResponse { request_id, .. }),
                ..
            }
            | BaseCommand {
                lookup_topic: Some(CommandLookupTopic { request_id, .. }),
                ..
            }
            | BaseCommand {
                lookup_topic_response: Some(CommandLookupTopicResponse { request_id, .. }),
                ..
            }
            | BaseCommand {
                producer: Some(CommandProducer { request_id, .. }),
                ..
            }
            | BaseCommand {
                producer_success: Some(CommandProducerSuccess { request_id, .. }),
                ..
            }
            | BaseCommand {
                unsubscribe: Some(CommandUnsubscribe { request_id, .. }),
                ..
            }
            | BaseCommand {
                seek: Some(CommandSeek { request_id, .. }),
                ..
            }
            | BaseCommand {
                success: Some(CommandSuccess { request_id, .. }),
                ..
            }
            | BaseCommand {
                error: Some(CommandError { request_id, .. }),
                ..
            }
            | BaseCommand {
                consumer_stats: Some(CommandConsumerStats { request_id, .. }),
                ..
            }
            | BaseCommand {
                consumer_stats_response: Some(CommandConsumerStatsResponse { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_last_message_id: Some(CommandGetLastMessageId { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_last_message_id_response:
                    Some(CommandGetLastMessageIdResponse { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_topics_of_namespace: Some(CommandGetTopicsOfNamespace { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_topics_of_namespace_response:
                    Some(CommandGetTopicsOfNamespaceResponse { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_schema: Some(CommandGetSchema { request_id, .. }),
                ..
            }
            | BaseCommand {
                get_schema_response: Some(CommandGetSchemaResponse { request_id, .. }),
                ..
            } => Some(RequestKey::RequestId(*request_id)),
            // the broker fails the sends it gets after fencing the topic (e.g. to unload it),
            // right before closing the producer: handle both alike
            BaseCommand {
                send_error:
                    Some(CommandSendError {
                        producer_id, error, ..
                    }),
                ..
            } if *error == ServerError::PersistenceError as i32 => {
                Some(RequestKey::CloseProducer {
                    producer_id: *producer_id,
                })
            }
            BaseCommand {
                send:
                    Some(CommandSend {
                        producer_id,
                        sequence_id,
                        ..
                    }),
                ..
            }
            | BaseCommand {
                send_error:
                    Some(CommandSendError {
                        producer_id,
                        sequence_id,
                        ..
                    }),
                ..
            }
            | BaseCommand {
                send_receipt:
                    Some(CommandSendReceipt {
                        producer_id,
                        sequence_id,
                        ..
                    }),
                ..
            } => Some(RequestKey::ProducerSend {
                producer_id: *producer_id,
                sequence_id: *sequence_id,
            }),
            BaseCommand {
                active_consumer_change: Some(CommandActiveConsumerChange { consumer_id, .. }),
                ..
            }
            | BaseCommand {
                message: Some(CommandMessage { consumer_id, .. }),
                ..
            }
            | BaseCommand {
                flow: Some(CommandFlow { consumer_id, .. }),
                ..
            }
            | BaseCommand {
                redeliver_unacknowledged_messages:
                    Some(CommandRedeliverUnacknowledgedMessages { consumer_id, .. }),
                ..
            }
            | BaseCommand {
                reached_end_of_topic: Some(CommandReachedEndOfTopic { consumer_id }),
                ..
            }
            | BaseCommand {
                ack: Some(CommandAck { consumer_id, .. }),
                ..
            } => Some(RequestKey::Consumer {
                consumer_id: *consumer_id,
            }),
            BaseCommand {
                close_consumer:
                    Some(CommandCloseConsumer {
                        consumer_id,
                        request_id,
                    }),
                ..
            } => Some(RequestKey::CloseConsumer {
                consumer_id: *consumer_id,
                request_id: *request_id,
            }),
            BaseCommand {
                close_producer: Some(CommandCloseProducer { producer_id, .. }),
                ..
            } => Some(RequestKey::CloseProducer {
                producer_id: *producer_id,
            }),
            BaseCommand {
                auth_challenge: Some(CommandAuthChallenge { .. }),
                ..
            } => Some(RequestKey::AuthChallenge),
            BaseCommand {
                connect: Some(_), ..
            }
            | BaseCommand {
                connected: Some(_), ..
            }
            | BaseCommand { ping: Some(_), .. }
            | BaseCommand { pong: Some(_), .. } => None,
            _ => {
                match base_command::Type::try_from(self.command.r#type) {
                    Ok(type_) => {
                        warn!(
                            "Unexpected payload for command of type {:?}. This is likely a bug!",
                            type_
                        );
                    }
                    Err(unknown_enum) => {
                        warn!(
                            "Received BaseCommand of unexpected type {}: {}",
                            self.command.r#type, unknown_enum
                        );
                    }
                }
                None
            }
        }
    }
}

/// tokio and async-std codec for Pulsar messages
pub struct Codec;

#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
impl tokio_util::codec::Encoder<Message> for Codec {
    type Error = ConnectionError;

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), ConnectionError> {
        let payload = item.payload.transpose()?;
        let command_size = item.command.encoded_len();
        let metadata_size = payload
            .as_ref()
            .map(|p| p.metadata.encoded_len())
            .unwrap_or(0);
        let payload_size = payload.as_ref().map(|p| p.data.len()).unwrap_or(0);
        let header_size = if payload.is_some() { 18 } else { 8 };
        // Total size does not include the size of the 'totalSize' field, so we subtract 4
        let total_size = command_size + metadata_size + payload_size + header_size - 4;
        let mut buf = Vec::with_capacity(total_size + 4);

        // Simple command frame
        buf.put_u32(total_size as u32);
        buf.put_u32(command_size as u32);
        item.command.encode(&mut buf)?;

        // Payload command frame
        if let Some(payload) = &payload {
            buf.put_u16(CHECKSUM_MAGIC);

            let crc_offset = buf.len();
            buf.put_u32(0); // NOTE: Checksum (CRC32c). Overrwritten later to avoid copying.

            let metadata_offset = buf.len();
            buf.put_u32(metadata_size as u32);
            payload.metadata.encode(&mut buf)?;
            buf.put(&payload.data[..]);

            let crc = CRC_CASTAGNOLI.checksum(&buf[metadata_offset..]);
            let mut crc_buf: &mut [u8] = &mut buf[crc_offset..metadata_offset];
            crc_buf.put_u32(crc);
        }
        if dst.remaining_mut() < buf.len() {
            dst.reserve(buf.len());
        }
        dst.put_slice(&buf);
        trace!("Encoder sending {} bytes", buf.len());
        //        println!("Wrote message {:?}", item);
        Ok(())
    }
}

#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
impl tokio_util::codec::Decoder for Codec {
    type Item = Message;
    type Error = ConnectionError;

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Message>, ConnectionError> {
        trace!("Decoder received {} bytes", src.len());
        if src.len() >= 4 {
            let mut buf = Cursor::new(src);
            // `messageSize` refers only to _remaining_ message size, so we add 4 to get total frame
            // size
            let message_size = buf.get_u32() as usize + 4;
            let src = buf.into_inner();
            if src.len() >= message_size {
                let msg = {
                    let (buf, command_frame) =
                        command_frame(&src[..message_size]).map_err(|err| {
                            ConnectionError::Decoding(format!(
                                "Error decoding command frame: {err:?}"
                            ))
                        })?;
                    let command = BaseCommand::decode(command_frame.command)?;

                    let payload = if !buf.is_empty() {
                        Some(decode_payload(&command, buf)?)
                    } else {
                        None
                    };

                    Message { command, payload }
                };

                //TODO advance as we read, rather than this weird post thing
                src.advance(message_size);
                //                println!("Read message {:?}", &msg);
                return Ok(Some(msg));
            }
        }
        Ok(None)
    }
}

#[cfg(any(
    feature = "async-std-runtime",
    feature = "async-std-rustls-runtime-aws-lc-rs",
    feature = "async-std-rustls-runtime-ring"
))]
impl asynchronous_codec::Encoder for Codec {
    type Item<'a> = Message;
    type Error = ConnectionError;

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn encode(&mut self, item: Message, dst: &mut BytesMut) -> Result<(), ConnectionError> {
        let payload = item.payload.transpose()?;
        let command_size = item.command.encoded_len();
        let metadata_size = payload
            .as_ref()
            .map(|p| p.metadata.encoded_len())
            .unwrap_or(0);
        let payload_size = payload.as_ref().map(|p| p.data.len()).unwrap_or(0);
        let header_size = if payload.is_some() { 18 } else { 8 };
        // Total size does not include the size of the 'totalSize' field, so we subtract 4
        let total_size = command_size + metadata_size + payload_size + header_size - 4;
        let mut buf = Vec::with_capacity(total_size + 4);

        // Simple command frame
        buf.put_u32(total_size as u32);
        buf.put_u32(command_size as u32);
        item.command.encode(&mut buf)?;

        // Payload command frame
        if let Some(payload) = &payload {
            buf.put_u16(CHECKSUM_MAGIC);

            let crc_offset = buf.len();
            buf.put_u32(0); // NOTE: Checksum (CRC32c). Overrwritten later to avoid copying.

            let metadata_offset = buf.len();
            buf.put_u32(metadata_size as u32);
            payload.metadata.encode(&mut buf)?;
            buf.put(&payload.data[..]);

            let crc = CRC_CASTAGNOLI.checksum(&buf[metadata_offset..]);
            let mut crc_buf: &mut [u8] = &mut buf[crc_offset..metadata_offset];
            crc_buf.put_u32(crc);
        }
        if dst.remaining_mut() < buf.len() {
            dst.reserve(buf.len());
        }
        dst.put_slice(&buf);
        trace!("Encoder sending {} bytes", buf.len());
        //        println!("Wrote message {:?}", item);
        Ok(())
    }
}

#[cfg(any(
    feature = "async-std-runtime",
    feature = "async-std-rustls-runtime-aws-lc-rs",
    feature = "async-std-rustls-runtime-ring"
))]
impl asynchronous_codec::Decoder for Codec {
    type Item = Message;
    type Error = ConnectionError;

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Message>, ConnectionError> {
        trace!("Decoder received {} bytes", src.len());
        if src.len() >= 4 {
            let mut buf = Cursor::new(src);
            // `messageSize` refers only to _remaining_ message size, so we add 4 to get total frame
            // size
            let message_size = buf.get_u32() as usize + 4;
            let src = buf.into_inner();
            if src.len() >= message_size {
                let msg = {
                    let (buf, command_frame) =
                        command_frame(&src[..message_size]).map_err(|err| {
                            ConnectionError::Decoding(format!(
                                "Error decoding command frame: {err:?}"
                            ))
                        })?;
                    let command = BaseCommand::decode(command_frame.command)?;

                    let payload = if !buf.is_empty() {
                        Some(decode_payload(&command, buf)?)
                    } else {
                        None
                    };

                    Message { command, payload }
                };

                //TODO advance as we read, rather than this weird post thing
                src.advance(message_size);
                //                println!("Read message {:?}", &msg);
                return Ok(Some(msg));
            }
        }
        Ok(None)
    }
}

/// message payload
#[derive(Debug, Clone)]
pub struct Payload {
    /// message metadata added by Pulsar
    pub metadata: Metadata,
    /// raw message data
    pub data: Vec<u8>,
}

/// What is left of the payload of a message with a wrong checksum
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DamagedPayload {
    /// The flow permits that the broker took for the message: one for each message of a batch.
    /// `None` if the number of messages is damaged too, as far as the client can tell.
    pub permits: Option<u32>,
}

impl DamagedPayload {
    /// `payload` is the data and the metadata, if the client can tell where they start and end.
    fn new(payload: Option<(&[u8], &[u8])>) -> Self {
        let permits = payload.and_then(|(data, metadata)| {
            let metadata = BatchMetadata::decode(metadata).ok()?;
            let Some(permits) = metadata.num_messages_in_batch else {
                return Some(1); // not a batch
            };
            let permits = u32::try_from(permits).ok()?;
            // Each message of a batch starts with 4 bytes for a size. The broker has this limit too,
            // for example in Pulsar 5.0.2. Without it, one damaged bit could ask for millions of
            // messages.
            let batch_size = data.len().max(metadata.uncompressed_size() as usize);
            (1..=batch_size / 4)
                .contains(&(permits as usize))
                .then_some(permits)
        });
        DamagedPayload { permits }
    }
}

/// The fields of the metadata that tell the permits. All fields together fail to decode if one of
/// the texts is damaged, because it is no longer UTF-8.
#[derive(Clone, PartialEq, ImplProtobuf)]
struct BatchMetadata {
    #[prost(uint32, optional, tag = "9")]
    uncompressed_size: Option<u32>,
    #[prost(int32, optional, tag = "11")]
    num_messages_in_batch: Option<i32>,
}

impl From<DamagedPayload> for ConnectionError {
    fn from(_: DamagedPayload) -> Self {
        ConnectionError::Decoding("Checksum mismatch, invalid payload".to_string())
    }
}

struct CommandFrame<'a> {
    #[allow(dead_code)]
    total_size: u32,
    #[allow(dead_code)]
    command_size: u32,
    command: &'a [u8],
}

#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn command_frame<'a>(i: &'a [u8]) -> IResult<&'a [u8], CommandFrame<'a>> {
    let (i, total_size) = be_u32(i)?;
    let (i, command_size) = be_u32(i)?;
    let (i, command) = take(command_size)(i)?;

    Ok((
        i,
        CommandFrame {
            total_size,
            command_size,
            command,
        },
    ))
}

/// Returns what the checksum covers, the magic number and the checksum.
#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn checksum_frame(i: &[u8]) -> IResult<&[u8], (u16, u32)> {
    let (i, magic_number) = be_u16(i)?;
    let (i, checksum) = be_u32(i)?;

    Ok((i, (magic_number, checksum)))
}

/// Returns the data and the metadata of a payload.
#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn metadata_frame(i: &[u8]) -> IResult<&[u8], &[u8]> {
    let (i, metadata_size) = be_u32(i)?;
    take(metadata_size)(i)
}

/// Decodes what follows the command in a frame.
///
/// Only a message for a consumer can be damaged without an error: the consumer acks it, and the
/// connection goes on. An error ends the connection.
#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn decode_payload(
    command: &BaseCommand,
    frame: &[u8],
) -> Result<Result<Payload, DamagedPayload>, ConnectionError> {
    let decoding_error =
        |err| ConnectionError::Decoding(format!("Error decoding payload frame: {err:?}"));
    let (checked, (magic_number, checksum)) = checksum_frame(frame).map_err(decoding_error)?;
    if magic_number != CHECKSUM_MAGIC {
        // a producer can leave the checksum out, so this does not tell that the message is damaged
        return Err(ConnectionError::Decoding(
            "Payload without a checksum".to_string(),
        ));
    }

    let payload = metadata_frame(checked);
    if CRC_CASTAGNOLI.checksum(checked) == checksum {
        let (data, metadata) = payload.map_err(decoding_error)?;
        return Ok(Ok(Payload {
            metadata: decode_metadata(metadata)?,
            data: data.to_vec(),
        }));
    }
    // the size of the metadata can be damaged too
    let damaged = DamagedPayload::new(payload.ok());
    if command.message.is_none() {
        return Err(damaged.into());
    }
    Ok(Err(damaged))
}

/// Decodes the metadata of an entry, or of a message in a batch.
///
/// Producers in other languages can send any bytes as a text, for example as a key, but `prost`
/// refuses what is not UTF-8. The broker would send such a message again and again. So the wrong
/// bytes become U+FFFD, as in the Java client.
fn decode_metadata<M: ImplProtobuf + Default>(encoded: &[u8]) -> Result<M, prost::DecodeError> {
    M::decode(encoded).or_else(|error| {
        let decodes = |field: &[u8]| M::decode(field).is_ok();
        let replaced = replace_invalid_texts(encoded, &decodes).map_err(|_| error)?;
        M::decode(&replaced[..])
    })
}

/// Replaces the bytes that are not UTF-8 in the texts of an encoded message.
///
/// `decodes` tells whether the message can be decoded if this is its only field. So the generated
/// types tell which fields are texts, and no list of them can differ from the `.proto` file.
fn replace_invalid_texts(
    mut message: &[u8],
    decodes: &dyn Fn(&[u8]) -> bool,
) -> Result<Vec<u8>, prost::DecodeError> {
    let mut replaced = Vec::with_capacity(message.len());
    while !message.is_empty() {
        let start = message;
        let (tag, wire_type) = decode_key(&mut message)?;
        let mut value = message;
        skip_field(wire_type, tag, &mut message, DecodeContext::default())?;
        let field = &start[..start.len() - message.len()];
        if wire_type != WireType::LengthDelimited || decodes(field) {
            replaced.extend_from_slice(field);
            continue;
        }

        let length = decode_varint(&mut value)?;
        let value = &value[..length as usize];
        let field_with = |value: &[u8]| {
            let mut field = Vec::with_capacity(value.len() + 10);
            encode_key(tag, wire_type, &mut field);
            encode_varint(value.len() as u64, &mut field);
            field.extend_from_slice(value);
            field
        };
        // a 0 is a valid text, but no message starts with it, because there is no field 0
        if decodes(&field_with(&[0])) {
            let text = String::from_utf8_lossy(value);
            replaced.extend(field_with(text.as_bytes()));
        } else if decodes(&field_with(&[])) {
            // a message, for example a property
            let message = replace_invalid_texts(value, &|field| decodes(&field_with(field)))?;
            replaced.extend(field_with(&message));
        } else {
            // a number cannot have this wire type
            replaced.extend_from_slice(field);
        }
    }
    Ok(replaced)
}

pub(crate) struct BatchedMessage {
    pub metadata: SingleMessageMetadata,
    pub payload: Vec<u8>,
}

#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn batched_message(i: &[u8]) -> IResult<&[u8], BatchedMessage> {
    let (i, metadata_size) = be_u32(i)?;
    let (i, metadata) = verify(
        map_res(
            take(metadata_size),
            decode_metadata::<SingleMessageMetadata>,
        ),
        // payload_size is defined as i32 in protobuf
        |metadata| metadata.payload_size >= 0,
    )(i)?;

    let (i, payload) = take(metadata.payload_size as u32)(i)?;

    Ok((
        i,
        BatchedMessage {
            metadata,
            payload: payload.to_vec(),
        },
    ))
}

#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
pub(crate) fn parse_batched_message(
    count: u32,
    payload: &[u8],
) -> Result<Vec<BatchedMessage>, ConnectionError> {
    let (_, result) =
        nom::multi::count(batched_message, count as usize)(payload).map_err(|err| {
            ConnectionError::Decoding(format!("Error decoding batched messages: {err:?}"))
        })?;
    Ok(result)
}

impl BatchedMessage {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) fn serialize(&self, w: &mut Vec<u8>) {
        w.put_u32(self.metadata.encoded_len() as u32);
        let _ = self.metadata.encode(w);
        w.put_slice(&self.payload);
    }
}

pub mod proto {
    #![allow(clippy::all)]
    include!(concat!(env!("OUT_DIR"), "/pulsar.proto.rs"));

    //trait implementations used in Consumer::unacked_messages
    impl Eq for MessageIdData {}

    impl std::hash::Hash for MessageIdData {
        #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.ledger_id.hash(state);
            self.entry_id.hash(state);
            self.partition.hash(state);
            self.batch_index.hash(state);
            self.ack_set.hash(state);
            self.batch_size.hash(state);
        }
    }

    pub fn client_version() -> String {
        format!("{}-v{}", "pulsar-rs", env!("CARGO_PKG_VERSION"))
    }
}

impl From<prost::EncodeError> for ConnectionError {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn from(e: prost::EncodeError) -> Self {
        ConnectionError::Encoding(e.to_string())
    }
}

impl From<prost::DecodeError> for ConnectionError {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn from(e: prost::DecodeError) -> Self {
        ConnectionError::Decoding(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use prost::Message as _;
    use tokio_util::codec::{Decoder, Encoder};

    use super::{decode_metadata, replace_invalid_texts, CRC_CASTAGNOLI};
    use crate::{
        connection::RequestKey,
        error::ConnectionError,
        message::{
            proto::{
                BaseCommand, CommandMessage, CommandSend, CommandSendError, CompressionType,
                EncryptionKeys, KeyValue, ServerError, SingleMessageMetadata,
            },
            Codec, DamagedPayload, Message, Metadata, Payload,
        },
        test_utils::make_texts_invalid,
    };

    #[test]
    fn send_persistence_error_is_handled_as_producer_close() {
        let send_error = |error: ServerError| Message {
            command: BaseCommand {
                send_error: Some(CommandSendError {
                    producer_id: 1,
                    sequence_id: 2,
                    error: error as i32,
                    message: "fenced".to_string(),
                }),
                ..Default::default()
            },
            payload: None,
        };
        assert_eq!(
            send_error(ServerError::PersistenceError).request_key(),
            Some(RequestKey::CloseProducer { producer_id: 1 })
        );
        assert_eq!(
            send_error(ServerError::NotAllowedError).request_key(),
            Some(RequestKey::ProducerSend {
                producer_id: 1,
                sequence_id: 2
            })
        );
    }

    #[test]
    fn parse_simple_command() {
        let input: &[u8] = &[
            0, 0, 0, 34, 0, 0, 0, 30, 8, 2, 18, 26, 10, 16, 112, 117, 108, 115, 97, 114, 45, 114,
            115, 45, 118, 54, 46, 48, 46, 48, 32, 12, 42, 4, 110, 111, 110, 101,
        ];

        let message = Codec.decode(&mut input.into()).unwrap().unwrap();

        {
            let connect = message.command.connect.as_ref().unwrap();
            assert_eq!(connect.client_version, "pulsar-rs-v6.0.0");
            assert_eq!(connect.auth_method_name.as_ref().unwrap(), "none");
            assert_eq!(connect.protocol_version.as_ref().unwrap(), &12);
        }

        let mut output = BytesMut::with_capacity(38);
        Codec.encode(message, &mut output).unwrap();
        assert_eq!(&output, input);
    }

    #[test]
    fn parse_payload_command() {
        let input: &[u8] = &[
            0x00, 0x00, 0x00, 0x3D, 0x00, 0x00, 0x00, 0x08, 0x08, 0x06, 0x32, 0x04, 0x08, 0x00,
            0x10, 0x08, 0x0E, 0x01, 0x42, 0x83, 0x54, 0xB5, 0x00, 0x00, 0x00, 0x19, 0x0A, 0x0E,
            0x73, 0x74, 0x61, 0x6E, 0x64, 0x61, 0x6C, 0x6F, 0x6E, 0x65, 0x2D, 0x30, 0x2D, 0x33,
            0x10, 0x08, 0x18, 0xBE, 0xC0, 0xFC, 0x84, 0xD2, 0x2C, 0x68, 0x65, 0x6C, 0x6C, 0x6F,
            0x2D, 0x70, 0x75, 0x6C, 0x73, 0x61, 0x72, 0x2D, 0x38,
        ];

        let message = Codec.decode(&mut input.into()).unwrap().unwrap();
        {
            let send = message.command.send.as_ref().unwrap();
            assert_eq!(send.producer_id, 0);
            assert_eq!(send.sequence_id, 8);
        }

        {
            let payload = message.payload.as_ref().unwrap().as_ref().unwrap();
            assert_eq!(payload.metadata.producer_name, "standalone-0-3");
            assert_eq!(payload.metadata.sequence_id, 8);
            assert_eq!(payload.metadata.publish_time, 1533850624062);
        }

        let mut output = BytesMut::with_capacity(65);
        Codec.encode(message, &mut output).unwrap();
        assert_eq!(&output, input);
    }

    /// A message for a consumer, and the place of its payload.
    fn message_for_a_consumer(metadata: Metadata, data: &[u8]) -> (BytesMut, usize) {
        let command = BaseCommand {
            message: Some(CommandMessage::default()),
            ..Default::default()
        };
        let without_payload = Message {
            command: command.clone(),
            payload: None,
        };
        let mut frame = BytesMut::new();
        Codec.encode(without_payload, &mut frame).unwrap();
        let payload_offset = frame.len();

        let data = data.to_vec();
        let payload = Some(Ok(Payload { metadata, data }));
        let mut frame = BytesMut::new();
        Codec
            .encode(Message { command, payload }, &mut frame)
            .unwrap();
        (frame, payload_offset)
    }

    /// Decodes a frame, and makes sure that the codecs of both runtimes do the same.
    fn decode(frames: &mut BytesMut) -> Result<Option<Message>, ConnectionError> {
        #[cfg(any(
            feature = "async-std-runtime",
            feature = "async-std-rustls-runtime-aws-lc-rs",
            feature = "async-std-rustls-runtime-ring"
        ))]
        let (async_std, async_std_rest) = {
            let mut frames = frames.clone();
            let decoded = asynchronous_codec::Decoder::decode(&mut Codec, &mut frames);
            (format!("{decoded:?}"), frames)
        };
        let decoded = Codec.decode(frames);
        #[cfg(any(
            feature = "async-std-runtime",
            feature = "async-std-rustls-runtime-aws-lc-rs",
            feature = "async-std-rustls-runtime-ring"
        ))]
        assert_eq!(
            (async_std, async_std_rest),
            (format!("{decoded:?}"), frames.clone())
        );
        decoded
    }

    #[test]
    fn a_wrong_checksum_does_not_hide_the_permits_of_the_message() {
        let batch = |count| Metadata {
            producer_name: "producer".to_string(),
            num_messages_in_batch: Some(count),
            ..Default::default()
        };
        let compressed = |count, uncompressed_size| Metadata {
            compression: Some(CompressionType::Zstd as i32),
            uncompressed_size: Some(uncompressed_size),
            ..batch(count)
        };
        // in the payload: 2 bytes for the magic number, 4 for the checksum, 4 for the size of the
        // metadata, and the metadata, which starts with the name of the producer
        const CHECKSUM: usize = 2;
        const METADATA_SIZE: usize = 6;
        const PRODUCER_NAME_LENGTH: usize = 11;
        const PRODUCER_NAME: usize = 12;
        for (metadata, damaged_byte, permits) in [
            (Metadata::default(), CHECKSUM, Some(1)),
            (batch(3), CHECKSUM, Some(3)),
            // the metadata is damaged too
            (batch(3), METADATA_SIZE, None),
            (batch(3), PRODUCER_NAME_LENGTH, None),
            // the name of the producer is no longer UTF-8
            (batch(3), PRODUCER_NAME, Some(3)),
            // more messages than fit in the 12 bytes of data
            (batch(4), CHECKSUM, None),
            (batch(i32::MAX), CHECKSUM, None),
            (batch(0), CHECKSUM, None),
            (batch(-3), CHECKSUM, None),
            (compressed(100, 400), CHECKSUM, Some(100)),
            (compressed(101, 400), CHECKSUM, None),
        ] {
            let case = format!("{metadata:?} with a damaged byte {damaged_byte}");
            let (mut frames, payload) = message_for_a_consumer(metadata, &[0; 12]);
            frames[payload + damaged_byte] ^= 0xff;
            let (next, _) = message_for_a_consumer(batch(1), b"next");
            frames.extend_from_slice(&next);

            let damaged = decode(&mut frames).unwrap().unwrap();
            assert!(damaged.command.message.is_some(), "{case}");
            let payload = damaged.payload.unwrap().unwrap_err();
            assert_eq!(payload, DamagedPayload { permits }, "{case}");
            let next = decode(&mut frames).unwrap().unwrap();
            assert_eq!(next.payload.unwrap().unwrap().data, b"next", "{case}");
            assert!(frames.is_empty(), "{case}");
        }
    }

    /// An ack would lose an intact message.
    #[test]
    fn a_message_with_a_right_or_without_a_checksum_is_not_damaged() {
        let (frame, payload) = message_for_a_consumer(Metadata::default(), b"data");

        // the metadata cannot be decoded, but it is what the producer sent
        let mut unknown = frame.clone();
        unknown[payload + 10] ^= 0xff;
        let checksum = CRC_CASTAGNOLI.checksum(&unknown[payload + 6..]);
        unknown[payload + 2..payload + 6].copy_from_slice(&checksum.to_be_bytes());
        assert!(decode(&mut unknown).is_err());

        let mut without_checksum = BytesMut::from(&frame[..payload]);
        without_checksum.extend_from_slice(&frame[payload + 6..]);
        let size = without_checksum.len() as u32 - 4;
        without_checksum[..4].copy_from_slice(&size.to_be_bytes());
        assert!(decode(&mut without_checksum).is_err());
    }

    /// Nobody can ack it, and nobody would notice that it is missing.
    #[test]
    fn a_wrong_checksum_is_an_error_if_no_consumer_gets_the_payload() {
        let mut frame = BytesMut::new();
        let message = Message {
            command: BaseCommand {
                send: Some(CommandSend::default()),
                ..Default::default()
            },
            payload: Some(Ok(Payload {
                metadata: Metadata::default(),
                data: b"data".to_vec(),
            })),
        };
        Codec.encode(message, &mut frame).unwrap();
        *frame.last_mut().unwrap() ^= 1;
        assert!(decode(&mut frame).is_err());
    }

    fn property(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    /// Metadata with `text` in all texts, and `bytes` in fields that can have any bytes.
    fn metadata_with(text: &str, bytes: &[u8]) -> Metadata {
        Metadata {
            producer_name: text.to_string(),
            sequence_id: 1,
            publish_time: 2,
            properties: vec![
                property(text, "value"),
                property("key", "value"),
                property("key", text),
            ],
            replicated_from: Some(text.to_string()),
            partition_key: Some(text.to_string()),
            replicate_to: vec![text.to_string(), "cluster".to_string(), text.to_string()],
            num_messages_in_batch: Some(3),
            encryption_keys: vec![EncryptionKeys {
                key: text.to_string(),
                value: bytes.to_vec(),
                metadata: vec![property(text, text)],
            }],
            encryption_algo: Some(text.to_string()),
            ordering_key: Some(bytes.to_vec()),
            uuid: Some(text.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn only_the_wrong_bytes_of_a_text_are_replaced() {
        // U+FFFD has three bytes: with it, the size of a property or of the text itself needs one
        // more byte
        for rest in ["", &"x".repeat(113), &"x".repeat(122)] {
            let sent = format!("TEXT{rest}");
            let text = format!("T\u{fffd}XT{rest}");
            let bytes = [b"T\xffXT", rest.as_bytes()].concat();

            let mut encoded = metadata_with(&sent, sent.as_bytes()).encode_to_vec();
            make_texts_invalid(&mut encoded);
            let decoded = decode_metadata::<Metadata>(&encoded).unwrap();
            assert_eq!(decoded, metadata_with(&text, &bytes));

            let in_batch = |text: &str, bytes: &[u8]| SingleMessageMetadata {
                properties: vec![property("key", "value"), property(text, text)],
                partition_key: Some(text.to_string()),
                payload_size: 4,
                ordering_key: Some(bytes.to_vec()),
                ..Default::default()
            };
            let mut encoded = in_batch(&sent, sent.as_bytes()).encode_to_vec();
            make_texts_invalid(&mut encoded);
            let decoded = decode_metadata::<SingleMessageMetadata>(&encoded).unwrap();
            assert_eq!(decoded, in_batch(&text, &bytes));
        }
    }

    #[test]
    fn a_character_that_is_cut_is_replaced() {
        // the first byte of a character with two
        let encoded = [0x12, 1, 0xc3, 0x18, 4];
        let metadata = decode_metadata::<SingleMessageMetadata>(&encoded).unwrap();
        assert_eq!(metadata.partition_key.as_deref(), Some("\u{fffd}"));
        assert_eq!(metadata.payload_size, 4);
    }

    #[test]
    fn cut_metadata_is_an_error_also_with_invalid_texts() {
        let encoded = metadata_with("TEXT", b"TEXT").encode_to_vec();
        let mut with_invalid_texts = encoded.clone();
        make_texts_invalid(&mut with_invalid_texts);
        for end in 0..encoded.len() {
            let whole_fields = Metadata::decode(&encoded[..end]).is_ok();
            let decoded = decode_metadata::<Metadata>(&with_invalid_texts[..end]);
            assert_eq!(decoded.is_ok(), whole_fields, "the first {end} bytes");
        }
    }

    /// Or the depth of the search would have no limit.
    #[test]
    fn only_fields_with_a_message_are_searched_for_texts() {
        // `sequence_id` is a number, but this one has the wire type of a text
        let mut encoded = Vec::new();
        for _ in 0..20 {
            encoded = [&[0x12, encoded.len() as u8], &encoded[..]].concat();
        }
        assert!(decode_metadata::<Metadata>(&encoded).is_err());

        let attempts = std::cell::Cell::new(0);
        let decodes = |field: &[u8]| {
            attempts.set(attempts.get() + 1);
            Metadata::decode(field).is_ok()
        };
        let replaced = replace_invalid_texts(&encoded, &decodes).unwrap();
        assert_eq!(replaced, encoded);
        assert_eq!(attempts.get(), 3);
    }
}
