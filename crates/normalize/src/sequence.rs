//! Sequence number checks: detects missing messages, resends and restarted numbering.

use crate::codec::Position;
use serde::{Deserialize, Serialize};
use tp_schema::TsNs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SequenceOutcome {
    /// First message of this stream.
    First,
    Next,
    /// `missing` messages were missed, beginning with the one numbered `first`.
    Jump {
        first: u64,
        missing: u64,
    },
    /// A number we have already passed (resent or out of order).
    Replayed,
    /// The number is lower but the event is newer. The exchange restarted its numbering.
    Restarted,
    /// Covers numbers that we have already passed and new ones. Changes nothing, so the new ones are still missing.
    Overlap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Seen {
    id: u64,
    /// The latest exchange time seen so far. A resent message cannot be newer than this.
    latest: Option<TsNs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart: Option<Restart>,
}

/// The last time that the exchange restarted its numbering, by exchange time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Restart {
    /// The latest message with an old number.
    before: TsNs,
    /// The first message seen with a restarted one.
    at: TsNs,
}

/// Remembers the last number of one stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sequence(Option<Seen>);

impl Sequence {
    /// Whether no message has been seen yet.
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The highest number, or the last one since the numbering restarted.
    pub(crate) fn last(&self) -> Option<u64> {
        self.0.map(|seen| seen.id)
    }

    /// Whether this exchange time is later than all before it.
    pub(crate) fn is_later(&self, ts_event: Option<TsNs>) -> bool {
        let latest = self.0.and_then(|seen| seen.latest);
        matches!((ts_event, latest), (Some(now), Some(latest)) if now > latest)
    }

    /// Whether this message has a number from before the last restart. Any line can still deliver one, late or once more
    /// after a reconnect.
    pub(crate) fn is_outdated(&self, last: u64, ts_event: Option<TsNs>) -> bool {
        let Some((seen, now)) = self.0.zip(ts_event) else { return false };
        // Between the two times, lower numbers can be the first ones after the restart.
        seen.restart.is_some_and(|r| now <= r.before || now < r.at && last > seen.id)
    }

    /// The exchange time of the latest message before the last restart.
    pub(crate) fn before_restart(&self) -> Option<TsNs> {
        self.0.and_then(|seen| seen.restart).map(|restart| restart.before)
    }

    /// Takes note of the exchange time of a message with a lower number that is accepted all the same.
    pub(crate) fn late(&mut self, ts_event: Option<TsNs>) {
        if let Some(seen) = &mut self.0 {
            seen.latest = seen.latest.max(ts_event);
        }
    }

    pub fn observe(&mut self, position: Position, ts_event: Option<TsNs>) -> SequenceOutcome {
        let (first, last) = position.ids();
        let later = self.is_later(ts_event);
        let Some(seen) = &mut self.0 else {
            self.0 = Some(Seen { id: last, latest: ts_event, restart: None });
            return SequenceOutcome::First;
        };
        if last <= seen.id {
            if last == seen.id || !later {
                return SequenceOutcome::Replayed;
            }
            let restart = seen.latest.zip(ts_event).map(|(before, at)| Restart { before, at });
            *seen = Seen { id: last, latest: ts_event, restart };
            return SequenceOutcome::Restarted;
        }
        let expected = seen.id + 1;
        if position.is_contiguous() && first < expected {
            return SequenceOutcome::Overlap;
        }
        *seen = Seen { id: last, latest: seen.latest.max(ts_event), ..*seen };
        if position.is_contiguous() && first > expected {
            SequenceOutcome::Jump { first: expected, missing: first - expected }
        } else {
            SequenceOutcome::Next
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(positions: &[Position]) -> Vec<SequenceOutcome> {
        let mut sequence = Sequence::default();
        positions.iter().map(|p| sequence.observe(*p, None)).collect()
    }

    #[test]
    fn contiguous_ids_report_how_many_are_missing() {
        let one = |id| Position::Contiguous { first: id, last: id };
        use SequenceOutcome::*;
        assert_eq!(
            run(&[one(7), one(8), one(11), one(11), one(9), one(12)]),
            [First, Next, Jump { first: 9, missing: 2 }, Replayed, Replayed, Next]
        );
    }

    /// An aggregate that covers trades 11 to 14 is not a jump.
    #[test]
    fn a_batch_covering_the_expected_id_is_not_a_jump() {
        let batch = |first, last| Position::Contiguous { first, last };
        use SequenceOutcome::*;
        assert_eq!(
            run(&[batch(10, 10), batch(11, 14), batch(16, 18)]),
            [First, Next, Jump { first: 15, missing: 1 }]
        );
    }

    #[test]
    fn a_batch_with_old_and_new_ids_changes_nothing() {
        let batch = |first, last| Position::Contiguous { first, last };
        use SequenceOutcome::*;
        assert_eq!(
            run(&[batch(10, 12), batch(12, 14), batch(9, 13), batch(13, 14), batch(15, 15)]),
            [First, Overlap, Overlap, Next, Next]
        );
    }

    #[test]
    fn increasing_ids_never_claim_a_loss() {
        use SequenceOutcome::*;
        let at = Position::Increasing;
        assert_eq!(run(&[at(5), at(900), at(900), at(901)]), [First, Next, Replayed, Next]);
    }

    /// A message whose time goes back by 1 ms is not mistaken for restarted numbering.
    #[test]
    fn only_a_later_event_time_proves_a_restart() {
        use SequenceOutcome::*;
        let mut sequence = Sequence::default();
        let mut at = |id, ms| {
            let position = Position::Contiguous { first: id, last: id };
            sequence.observe(position, Some(TsNs::from_ms(ms)))
        };
        let seen = [at(10, 100), at(11, 99), at(10, 100), at(11, 200), at(3, 201), at(4, 201)];
        assert_eq!(seen, [First, Next, Replayed, Replayed, Restarted, Next]);
    }
}
