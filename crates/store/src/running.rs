use tp_schema::*;

/// When the collector ran on a day, as far as one journal tells: from the first connection of each process until
/// its last entry.
pub(crate) struct Running {
    quiet_ns: i64,
    connected: bool,
    times: Vec<(TsNs, TsNs)>,
}

impl Running {
    /// The process of the day before goes on, unless the first entry tells otherwise.
    pub(crate) fn since(day_start: TsNs, quiet_ns: i64) -> Self {
        Running { quiet_ns, connected: true, times: vec![(day_start, day_start)] }
    }

    pub(crate) fn saw(&mut self, entry: &JournalEntry) {
        let now = entry.ts_recv();
        let connects = match entry {
            // A process makes its requests before it starts to collect.
            JournalEntry::Frame(RawFrame { origin: Origin::Rest { .. }, .. }) => return,
            JournalEntry::Signal(Signal { kind: SignalKind::ProcessStart { .. }, .. }) => {
                self.connected = false;
                return;
            }
            JournalEntry::Signal(Signal { kind: SignalKind::Disconnected { .. }, .. }) => false,
            _ => true,
        };
        match self.times.last_mut() {
            Some((_, to)) if self.connected && now.since(*to) <= self.quiet_ns => *to = now,
            _ => {
                self.connected = connects;
                self.times.extend(connects.then_some((now, now)));
            }
        }
    }

    /// The times of several journals together, in order and without overlaps.
    pub(crate) fn together(all: impl Iterator<Item = Running>, day_end: TsNs) -> Vec<(TsNs, TsNs)> {
        let until_midnight = |mut one: Running| {
            if let Some((_, to)) = one.times.last_mut()
                && one.connected
                && day_end.since(*to) <= one.quiet_ns
            {
                *to = day_end;
            }
            one.times
        };
        let mut times: Vec<_> = all.flat_map(until_midnight).filter(|(from, to)| from < to).collect();
        times.sort();
        times.dedup_by(|next, last| {
            let overlap = next.0 <= last.1;
            if overlap {
                last.1 = last.1.max(next.1);
            }
            overlap
        });
        times
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal(s: i64, kind: SignalKind) -> JournalEntry {
        JournalEntry::Signal(Signal { ts_recv: TsNs::from_s(s), kind })
    }

    fn start(s: i64) -> JournalEntry {
        signal(s, SignalKind::ProcessStart { streams: vec![] })
    }

    fn up(s: i64) -> JournalEntry {
        signal(s, SignalKind::Connected { conn: 1 })
    }

    fn down(s: i64) -> JournalEntry {
        signal(s, SignalKind::Disconnected { conn: 1, reason: "test".into() })
    }

    fn alive(s: i64) -> JournalEntry {
        signal(s, SignalKind::Alive { conn: 1 })
    }

    fn request(s: i64) -> JournalEntry {
        let origin = Origin::Rest { request: "contract size".into() };
        JournalEntry::Frame(RawFrame { ts_recv: TsNs::from_s(s), origin, payload: vec![] })
    }

    /// A day of 200 seconds. The collector is taken to be down after 35 seconds without an entry.
    fn ran(journals: &[&[JournalEntry]]) -> Vec<(i64, i64)> {
        let of_journal = |entries: &&[JournalEntry]| {
            let mut running = Running::since(TsNs(0), 35 * time::NS_PER_S);
            entries.iter().for_each(|e| running.saw(e));
            running
        };
        let times = Running::together(journals.iter().map(of_journal), TsNs::from_s(200));
        times.into_iter().map(|(from, to)| (from.0 / time::NS_PER_S, to.0 / time::NS_PER_S)).collect()
    }

    #[test]
    fn the_time_between_two_processes_does_not_count() {
        let evening = [alive(10), alive(20), request(24), start(25), up(26), alive(60), alive(90)];
        assert_eq!(ran(&[&evening]), [(0, 20), (26, 90)]);
        assert_eq!(ran(&[&[request(30), start(30), down(31), up(80), alive(100)]]), [(80, 100)]);
    }

    #[test]
    fn a_process_that_tries_to_connect_again_still_runs() {
        assert_eq!(ran(&[&[alive(10), down(40), down(70), up(100), alive(130), alive(165)]]), [(0, 200)]);
        // As on a computer that sleeps for a while.
        assert_eq!(ran(&[&[alive(10), alive(40), down(100), up(101), alive(130)]]), [(0, 40), (101, 130)]);
    }

    #[test]
    fn times_of_several_journals_are_joined() {
        let trades = [start(5), up(6), alive(40), start(41), up(43), alive(50)];
        let quotes = [start(5), up(8), alive(42), start(44), up(45), alive(60)];
        assert_eq!(ran(&[&trades, &quotes]), [(6, 42), (43, 60)]);
        assert_eq!(ran(&[&[], &trades]), [(6, 40), (43, 50)]);
    }
}
