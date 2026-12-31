use tp_schema::TsNs;

/// The direction of a message over the simulated network.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leg {
    /// Core to exchange.
    Request,
    /// The response to a request.
    Answer,
    /// Fills and order events pushed by the exchange.
    Stream,
}

/// When a message arrives. An empty list means it is lost, two entries mean it arrives twice.
pub trait Network {
    fn carry(&mut self, leg: Leg, now: TsNs) -> Vec<TsNs>;
}

/// Loses nothing and has a constant delay. The delay of market data is already part of the recording.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedLatency {
    pub request_ns: i64,
    pub answer_ns: i64,
}

impl Network for FixedLatency {
    fn carry(&mut self, leg: Leg, now: TsNs) -> Vec<TsNs> {
        let takes = if leg == Leg::Request { self.request_ns } else { self.answer_ns };
        vec![now.plus_ns(takes)]
    }
}

/// Responses get lost, arrive late or arrive twice. Works normally from `heals_at` on.
///
/// Stream messages are never lost. Inject disconnects with [`Disruption`](crate::Disruption).
pub struct FaultyNetwork {
    pub random: Box<dyn FnMut() -> u64>,
    /// One request or response in this many disappears, on average.
    pub lose_one_in: u64,
    /// One in this many arrives up to 8 seconds late, on average. Some exceed the 5-second
    /// validity of requests.
    pub late_one_in: u64,
    pub heals_at: TsNs,
}

impl FaultyNetwork {
    fn one_in(&mut self, n: u64) -> bool {
        (self.random)().is_multiple_of(n)
    }

    fn arrival(&mut self, now: TsNs) -> TsNs {
        let worst_ms = if self.one_in(self.late_one_in) { 8_000 } else { 50 };
        now.plus_ms(1 + ((self.random)() % worst_ms) as i64)
    }
}

impl Network for FaultyNetwork {
    fn carry(&mut self, leg: Leg, now: TsNs) -> Vec<TsNs> {
        if now >= self.heals_at {
            return vec![now.plus_ms(5)];
        }
        if leg != Leg::Stream && self.one_in(self.lose_one_in) {
            return vec![];
        }
        let mut arrivals = vec![self.arrival(now)];
        if leg == Leg::Answer && self.one_in(6) {
            arrivals.push(self.arrival(now));
        }
        arrivals
    }
}
