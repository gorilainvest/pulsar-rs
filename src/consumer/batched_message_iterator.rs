use crate::{
    error::ConnectionError,
    message::{parse_batched_message, proto::MessageIdData, BatchedMessage, Metadata},
    Payload,
};

pub struct BatchedMessageIterator {
    messages: std::vec::IntoIter<BatchedMessage>,
    message_id: MessageIdData,
    metadata: Metadata,
    total_messages: u32,
    current_index: u32,
}

impl BatchedMessageIterator {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn new(message_id: MessageIdData, payload: Payload) -> Result<Self, ConnectionError> {
        let total_messages = payload
            .metadata
            .num_messages_in_batch
            .expect("expected batched message") as u32;
        let messages = parse_batched_message(total_messages, &payload.data)?;

        Ok(Self {
            messages: messages.into_iter(),
            message_id,
            total_messages,
            metadata: payload.metadata,
            current_index: 0,
        })
    }

    /// The indexes of the messages that compaction removed from the batch. The broker keeps an
    /// empty message in the place of each one.
    pub(crate) fn compacted_out(&self) -> Vec<usize> {
        let messages = self.messages.as_slice().iter().enumerate();
        messages
            .filter(|(_, message)| message.metadata.compacted_out())
            .map(|(index, _)| index)
            .collect()
    }
}

impl Iterator for BatchedMessageIterator {
    type Item = (MessageIdData, Payload);

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn next(&mut self) -> Option<Self::Item> {
        let remaining = self.total_messages - self.current_index;
        if remaining == 0 {
            return None;
        }
        let index = self.current_index;
        self.current_index += 1;
        if let Some(batched_message) = self.messages.next() {
            let id = MessageIdData {
                batch_index: Some(index as i32),
                batch_size: Some(self.total_messages as i32),
                ..self.message_id.clone()
            };

            let metadata = Metadata {
                properties: batched_message.metadata.properties,
                partition_key: batched_message.metadata.partition_key,
                partition_key_b64_encoded: batched_message.metadata.partition_key_b64_encoded,
                ordering_key: batched_message.metadata.ordering_key,
                event_time: batched_message.metadata.event_time,
                null_value: batched_message.metadata.null_value,
                ..self.metadata.clone()
            };

            let payload = Payload {
                metadata,
                data: batched_message.payload,
            };

            Some((id, payload))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::proto::SingleMessageMetadata;

    /// The metadata that the application gets for each message of a batch.
    fn unbatched(batch: Metadata, messages: &[SingleMessageMetadata]) -> Vec<Metadata> {
        let mut data = Vec::new();
        for metadata in messages {
            let message = BatchedMessage {
                metadata: metadata.clone(),
                payload: vec![],
            };
            message.serialize(&mut data);
        }
        let metadata = Metadata {
            num_messages_in_batch: Some(messages.len() as i32),
            ..batch
        };
        BatchedMessageIterator::new(MessageIdData::default(), Payload { metadata, data })
            .unwrap()
            .map(|(_, payload)| payload.metadata)
            .collect()
    }

    /// Java, C++ and Go copy the key of the first message to the batch.
    #[test]
    fn a_message_without_a_key_does_not_get_the_one_of_its_batch() {
        let batch = Metadata {
            partition_key: Some("a".into()),
            ordering_key: Some(b"o".to_vec()),
            event_time: Some(7),
            ..Default::default()
        };
        let with_key = SingleMessageMetadata {
            partition_key: Some("a".into()),
            ..Default::default()
        };
        let messages = unbatched(batch, &[with_key, SingleMessageMetadata::default()]);
        let own = messages
            .into_iter()
            .map(|m| (m.partition_key, m.ordering_key, m.event_time));
        assert_eq!(
            own.collect::<Vec<_>>(),
            [(Some("a".to_owned()), None, None), (None, None, None)]
        );
    }

    #[test]
    fn a_null_value_in_a_batch_is_still_null() {
        let null = SingleMessageMetadata {
            null_value: Some(true),
            ..Default::default()
        };
        let messages = unbatched(
            Metadata::default(),
            &[null, SingleMessageMetadata::default()],
        );
        let nulls = messages.iter().map(|m| m.null_value());
        assert_eq!(nulls.collect::<Vec<_>>(), [true, false]);
    }

    #[test]
    fn per_message_b64_flag_not_taken_from_batch_envelope() {
        let messages = [
            BatchedMessage {
                metadata: SingleMessageMetadata {
                    partition_key: Some("plain-key".into()),
                    partition_key_b64_encoded: Some(false),
                    payload_size: 1,
                    ..Default::default()
                },
                payload: b"a".to_vec(),
            },
            BatchedMessage {
                metadata: SingleMessageMetadata {
                    partition_key: Some("YmluYXJ5".into()),
                    partition_key_b64_encoded: Some(true),
                    payload_size: 1,
                    ..Default::default()
                },
                payload: b"b".to_vec(),
            },
        ];

        let mut data = Vec::new();
        for message in &messages {
            message.serialize(&mut data);
        }

        // Envelope flag deliberately disagrees with the first message. Before the
        // fix, `..self.metadata.clone()` leaked this onto every batch member.
        let payload = Payload {
            metadata: Metadata {
                producer_name: "test".into(),
                sequence_id: 0,
                publish_time: 0,
                num_messages_in_batch: Some(2),
                partition_key_b64_encoded: Some(true),
                ..Default::default()
            },
            data,
        };

        let expanded: Vec<_> = BatchedMessageIterator::new(
            MessageIdData {
                ledger_id: 1,
                entry_id: 2,
                ..Default::default()
            },
            payload,
        )
        .unwrap()
        .collect();

        assert_eq!(expanded.len(), 2);
        assert_eq!(
            expanded[0].1.metadata.partition_key.as_deref(),
            Some("plain-key")
        );
        assert_eq!(
            expanded[0].1.metadata.partition_key_b64_encoded,
            Some(false),
            "per-message flag must win over the batch envelope"
        );
        assert_eq!(expanded[1].1.metadata.partition_key_b64_encoded, Some(true));
    }
}
