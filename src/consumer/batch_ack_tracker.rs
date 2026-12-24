use std::collections::BTreeMap;

use crate::{consumer::negative_ack_tracker::NegativeAckTracker, message::proto::MessageIdData};

/// Limit for batches that stay incomplete, for example because the broker sent them to another
/// consumer after a nack, or because the application never acks on a compacted topic.
const MAX_BATCHES: usize = 50_000;

/// The batches that are done only in part. A message is done once the application acked it, or once
/// it is in the dead letter topic. The messages that compaction removed are always done.
///
/// The broker stores a batch as one entry, and an ack always covers the whole entry. Sent for the
/// first acked message, it would lose the other messages if the application never gets to them.
#[derive(Debug, Default)]
pub(crate) struct BatchAckTracker {
    /// by ledger id and entry id
    batches: BTreeMap<(u64, u64), Batch>,
    /// goes up when the broker starts again to send everything that is not acked
    generation: u64,
}

#[derive(Debug)]
struct Batch {
    /// of the newest message that is done, or of the delivery that made the record
    generation: u64,
    /// one bit for each message
    acked: Vec<u64>,
}

impl BatchAckTracker {
    /// The generation of the messages that arrive now.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// The client has a new subscription. The broker sends all entries again that are not acked,
    /// or all from a new position after a seek.
    pub(crate) fn reconnected(&mut self) {
        self.batches.clear();
        self.generation += 1;
    }

    /// This consumer is now the active one of its subscription. The broker sends the entries again
    /// that are not acked, but not always, so the acks still count.
    pub(crate) fn took_over(&mut self) {
        self.generation += 1;
    }

    /// The broker sent this entry. If it sends an entry again after a nack or the resend delay,
    /// the application gets only the messages that it did not ack. In a new generation, it gets
    /// all of them. It never gets the messages that compaction removed, so they count as acked.
    pub(crate) fn delivered(
        &mut self,
        entry_id: &MessageIdData,
        generation: u64,
        compacted_out: &[usize],
    ) {
        let entry = entry_of(entry_id);
        let batch = self.batches.get(&entry);
        if batch.is_some_and(|batch| batch.generation < self.generation) {
            self.batches.remove(&entry);
        }
        for index in compacted_out {
            self.record(entry, Some(generation)).ack(*index, false);
        }
        self.drop_oldest_over_limit(entry);
    }

    /// The record of a batch. The generation is unknown if the application acks an id, which then
    /// counts as a current one.
    fn record(&mut self, entry: (u64, u64), generation: Option<u64>) -> &mut Batch {
        // the message can be from an earlier consumer of this topic, with a higher generation
        let generation = generation.unwrap_or(self.generation).min(self.generation);
        let batch = self.batches.entry(entry).or_insert(Batch {
            generation,
            acked: Vec::new(),
        });
        batch.generation = batch.generation.max(generation);
        batch
    }

    fn drop_oldest_over_limit(&mut self, newest: (u64, u64)) {
        if self.batches.len() > MAX_BATCHES {
            // the broker still has the batch, and sends it again after a reconnection
            let oldest = self.batches.keys().find(|key| **key != newest).copied();
            oldest.and_then(|oldest| self.batches.remove(&oldest));
        }
    }

    /// Records that a message is done, and returns the id to ack on the broker, if any. The
    /// generation is unknown if the application acks an id.
    pub(crate) fn ack(
        &mut self,
        message_id: &MessageIdData,
        generation: Option<u64>,
        cumulative: bool,
    ) -> Option<MessageIdData> {
        let entry = entry_of(message_id);
        if cumulative {
            self.batches = self.batches.split_off(&entry);
        }
        let Some((index, size)) = place_in_batch(message_id) else {
            self.batches.remove(&entry);
            return Some(message_id.clone());
        };

        let entry_id = NegativeAckTracker::redelivery_message_id(message_id);
        if self.record(entry, generation).ack(index, cumulative) >= size {
            self.batches.remove(&entry);
            return Some(entry_id);
        }
        self.drop_oldest_over_limit(entry);

        // A cumulative ack still covers everything before the batch. Before the first entry of a
        // ledger this is entry -1, as in the Java client.
        cumulative.then(|| MessageIdData {
            entry_id: entry_id.entry_id.wrapping_sub(1),
            ..entry_id
        })
    }

    /// The application wants the message again, or the whole entry if the id has no batch index.
    pub(crate) fn nack(&mut self, message_id: &MessageIdData) {
        let entry = entry_of(message_id);
        match (message_id.batch_index, self.batches.get_mut(&entry)) {
            (Some(index), Some(batch)) => batch.nack(index),
            _ => {
                self.batches.remove(&entry);
            }
        }
    }

    /// Whether this message of an incomplete batch is done.
    pub(crate) fn is_acked(&self, message_id: &MessageIdData) -> bool {
        self.batches
            .get(&entry_of(message_id))
            .zip(message_id.batch_index)
            .is_some_and(|(batch, index)| batch.is_acked(index))
    }

    /// Whether a part of the entry of this message is done.
    pub(crate) fn is_partly_acked(&self, message_id: &MessageIdData) -> bool {
        self.batches.contains_key(&entry_of(message_id))
    }
}

impl Batch {
    /// Returns how many messages are acked.
    fn ack(&mut self, index: usize, cumulative: bool) -> usize {
        let (word, bit) = (index / 64, index % 64);
        if self.acked.len() <= word {
            self.acked.resize(word + 1, 0);
        }
        if cumulative {
            self.acked[..word].fill(u64::MAX);
            self.acked[word] |= u64::MAX >> (63 - bit);
        } else {
            self.acked[word] |= 1 << bit;
        }
        self.acked.iter().map(|w| w.count_ones() as usize).sum()
    }

    fn nack(&mut self, index: i32) {
        if let Some(word) = self.acked.get_mut(index as usize / 64) {
            *word &= !(1 << (index % 64));
        }
    }

    fn is_acked(&self, index: i32) -> bool {
        self.acked
            .get(index as usize / 64)
            .is_some_and(|word| word & (1 << (index % 64)) != 0)
    }
}

fn entry_of(message_id: &MessageIdData) -> (u64, u64) {
    (message_id.ledger_id, message_id.entry_id)
}

/// The index of a message in its batch, and the size of the batch.
///
/// `None` if an ack for the id goes to the broker as it is: the id stands for the whole entry, or
/// does not tell the size, or tells the broker itself which messages are acked.
fn place_in_batch(message_id: &MessageIdData) -> Option<(usize, usize)> {
    let index = usize::try_from(message_id.batch_index?).ok()?;
    let size = usize::try_from(message_id.batch_size?).ok()?;
    (index < size && message_id.ack_set.is_empty()).then_some((index, size))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(entry_id: u64) -> MessageIdData {
        MessageIdData {
            ledger_id: 1,
            entry_id,
            partition: Some(0),
            ..Default::default()
        }
    }

    fn message(entry_id: u64, index: i32, size: i32) -> MessageIdData {
        MessageIdData {
            batch_index: Some(index),
            batch_size: Some(size),
            ..entry(entry_id)
        }
    }

    fn acked(tracker: &BatchAckTracker, entry_id: u64) -> Vec<i32> {
        (0..200)
            .filter(|index| tracker.is_acked(&message(entry_id, *index, 200)))
            .collect()
    }

    #[test]
    fn a_batch_is_acked_with_its_last_message() {
        for size in [1, 3, 64, 65, 130] {
            let mut tracker = BatchAckTracker::default();
            for index in (1..size).rev() {
                assert_eq!(tracker.ack(&message(5, index, size), None, false), None);
                // the same message again does not count twice
                assert_eq!(tracker.ack(&message(5, index, size), None, false), None);
            }
            assert_eq!(acked(&tracker, 5), Vec::from_iter(1..size));
            assert!(acked(&tracker, 6).is_empty());

            let last = tracker.ack(&message(5, 0, size), None, false);
            assert_eq!(last, Some(entry(5)));
            assert!(tracker.batches.is_empty());
        }
    }

    #[test]
    fn a_cumulative_ack_inside_a_batch_covers_what_comes_before() {
        for (size, index) in [(3, 1), (65, 63), (130, 64), (130, 128)] {
            let mut tracker = BatchAckTracker::default();
            tracker.ack(&message(4, 0, size), None, false);
            tracker.ack(&message(6, 0, size), None, false);

            let inside = tracker.ack(&message(5, index, size), None, true);
            assert_eq!(inside, Some(entry(4)));
            assert!(!tracker.is_partly_acked(&entry(4)));
            assert_eq!(acked(&tracker, 5), Vec::from_iter(0..=index));
            assert_eq!(acked(&tracker, 6), [0]);

            let last = tracker.ack(&message(5, size - 1, size), None, true);
            assert_eq!(last, Some(entry(5)));
            assert!(!tracker.is_partly_acked(&entry(5)));
        }
    }

    #[test]
    fn an_ack_for_a_whole_entry_goes_to_the_broker_as_it_is() {
        let without_size = MessageIdData {
            batch_size: None,
            ..message(5, 0, 3)
        };
        let with_ack_set = MessageIdData {
            ack_set: vec![6],
            ..message(5, 0, 3)
        };
        let ids = [entry(5), without_size, with_ack_set, message(5, -1, 0)];
        for id in ids {
            for cumulative in [false, true] {
                let mut tracker = BatchAckTracker::default();
                tracker.ack(&message(5, 1, 3), None, false);
                assert_eq!(tracker.ack(&id, None, cumulative), Some(id.clone()));
                assert!(tracker.batches.is_empty());
            }
        }
    }

    #[test]
    fn a_nacked_message_is_not_acked_anymore() {
        let mut tracker = BatchAckTracker::default();
        tracker.ack(&message(5, 0, 3), None, false);
        tracker.ack(&message(5, 1, 3), None, false);

        tracker.nack(&message(5, 0, 3));
        tracker.nack(&message(5, 70, 3));
        assert_eq!(acked(&tracker, 5), [1]);
        assert_eq!(tracker.ack(&message(5, 2, 3), None, false), None);

        tracker.nack(&entry(5));
        assert!(tracker.batches.is_empty());
    }

    #[test]
    fn a_batch_that_comes_again_after_a_reconnection_is_whole() {
        let mut tracker = BatchAckTracker::default();
        let old = Some(tracker.generation());
        tracker.ack(&message(5, 0, 3), old, false);
        tracker.reconnected();

        // the application still had these
        assert_eq!(tracker.ack(&message(5, 1, 3), old, false), None);
        assert_eq!(tracker.ack(&message(5, 2, 3), old, false), None);
        tracker.delivered(&entry(5), tracker.generation(), &[]);
        assert!(acked(&tracker, 5).is_empty());
    }

    #[test]
    fn an_ack_for_an_old_copy_does_not_undo_the_acks_for_the_new_one() {
        for first in [Some(0), Some(1), None] {
            let mut tracker = BatchAckTracker::default();
            tracker.reconnected();
            let new = Some(tracker.generation());
            tracker.delivered(&entry(5), tracker.generation(), &[]);
            tracker.ack(&message(5, 0, 3), first, false);
            tracker.ack(&message(5, 2, 3), new, false);

            // the broker sends it again after a nack
            tracker.delivered(&entry(5), tracker.generation(), &[]);
            assert_eq!(acked(&tracker, 5), [0, 2]);

            tracker.reconnected();
            // from a consumer that reconnected more often than this one
            tracker.ack(&message(5, 0, 3), Some(9), false);
            tracker.took_over();
            tracker.delivered(&entry(5), tracker.generation(), &[]);
            assert!(acked(&tracker, 5).is_empty());
        }
    }

    #[test]
    fn a_consumer_that_takes_over_keeps_its_acks_until_a_batch_comes_again() {
        let mut tracker = BatchAckTracker::default();
        let old = Some(tracker.generation());
        for entry_id in [5, 6] {
            tracker.ack(&message(entry_id, 0, 3), old, false);
        }
        tracker.took_over();
        for entry_id in [5, 6] {
            assert_eq!(tracker.ack(&message(entry_id, 1, 3), old, false), None);
        }
        // the broker sends only one of them again, and then once more after a nack
        tracker.delivered(&entry(6), tracker.generation(), &[]);
        assert!(acked(&tracker, 6).is_empty());
        tracker.ack(&message(6, 0, 3), Some(tracker.generation()), false);
        tracker.delivered(&entry(6), tracker.generation(), &[]);
        assert_eq!(acked(&tracker, 6), [0]);

        let last = tracker.ack(&message(5, 2, 3), old, false);
        assert_eq!(last, Some(entry(5)));
    }

    #[test]
    fn messages_that_compaction_removed_count_as_acked() {
        for last_ack_is_cumulative in [false, true] {
            let mut tracker = BatchAckTracker::default();
            tracker.delivered(&entry(5), tracker.generation(), &[0, 3]);
            tracker.took_over();
            tracker.delivered(&entry(5), tracker.generation(), &[0, 3]);
            assert_eq!(tracker.ack(&message(5, 1, 4), None, false), None);
            tracker.nack(&message(5, 1, 4));
            tracker.delivered(&entry(5), tracker.generation(), &[0, 3]);
            assert_eq!(acked(&tracker, 5), [0, 3]);

            if !last_ack_is_cumulative {
                assert_eq!(tracker.ack(&message(5, 1, 4), None, false), None);
            }
            let last = tracker.ack(&message(5, 2, 4), None, last_ack_is_cumulative);
            assert_eq!(last, Some(entry(5)));
            assert!(tracker.batches.is_empty());
        }
    }

    #[test]
    fn incomplete_batches_do_not_pile_up() {
        let mut tracker = BatchAckTracker::default();
        for entry_id in 1..=MAX_BATCHES as u64 + 1 {
            tracker.ack(&message(entry_id, 0, 3), None, false);
        }
        assert_eq!(tracker.batches.len(), MAX_BATCHES);
        assert!(!tracker.is_partly_acked(&entry(1)));
        // a batch that is complete at once needs no place
        let single = tracker.ack(&message(MAX_BATCHES as u64 + 2, 0, 1), None, false);
        assert_eq!(single, Some(entry(MAX_BATCHES as u64 + 2)));
        assert!(tracker.is_partly_acked(&entry(2)));
        // also a batch that is older than all others can complete
        assert_eq!(tracker.ack(&message(0, 0, 2), None, false), None);
        let last = tracker.ack(&message(0, 1, 2), None, false);
        assert_eq!(last, Some(entry(0)));

        for entry_id in 1..=MAX_BATCHES as u64 + 1 {
            tracker.delivered(&entry(entry_id), tracker.generation(), &[0]);
        }
        assert_eq!(tracker.batches.len(), MAX_BATCHES);
    }

    #[test]
    fn an_ack_by_id_counts_for_the_new_subscription() {
        let mut tracker = BatchAckTracker::default();
        tracker.reconnected();
        // a message from before the reconnection, and an id
        assert_eq!(tracker.ack(&message(1, 0, 3), Some(0), false), None);
        assert_eq!(tracker.ack(&message(1, 1, 3), None, false), None);

        tracker.delivered(&entry(1), tracker.generation(), &[]);
        assert!(tracker.is_acked(&message(1, 1, 3)));
    }
}
