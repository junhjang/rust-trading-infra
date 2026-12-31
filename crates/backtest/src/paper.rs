//! Paper trading: a simulated exchange in real time. Market data comes from outside, only
//! fills are simulated.

use crate::venue::{Fees, Said, SimVenue};
use std::collections::VecDeque;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::Duration;
use tp_execution::{VenueEvent, VenueRequest};
use tp_runtime::{EventSender, FeedSender, Gateway, Input};
use tp_schema::{Record, Symbol, TsNs, Venue};

enum Post {
    Request(VenueRequest),
    Market(Record),
    QuotesMissing(Symbol),
}

/// The core's end. Passes requests to the exchange thread.
#[derive(Clone)]
pub struct PaperGateway(Sender<Post>);

impl Gateway for PaperGateway {
    fn send(&mut self, request: VenueRequest) {
        // If the exchange thread is gone, treat it as no response. The engine settles that with a query.
        let _ = self.0.send(Post::Request(request));
    }
}

/// Feeds market data to both the exchange and the core, from one thread.
pub struct PaperFeed {
    venue: Sender<Post>,
    core: FeedSender<Input>,
}

impl PaperFeed {
    /// `false` if the receivers are gone.
    pub fn push(&mut self, record: Record) -> bool {
        self.venue.send(Post::Market(record.clone())).is_ok() && self.core.push(Input::Market(record)).is_ok()
    }

    /// Call this when the connection for market data is lost. Until the next quote, the simulated exchange fills
    /// nothing from the last one.
    pub fn quotes_missing(&self, symbol: Symbol) {
        // If the exchange thread is gone, the next `push` returns `false`.
        let _ = self.venue.send(Post::QuotesMissing(symbol));
    }
}

/// Starts the simulated exchange thread. Its answers go to `events`, and what is pushed to the [`PaperFeed`] goes to
/// `market`. It ends when all senders are gone and returns its state for auditing.
pub fn paper_venue(
    venue: Venue,
    fees: Fees,
    answer_ns: i64,
    events: EventSender<Input>,
    market: FeedSender<Input>,
    clock: impl Fn() -> TsNs + Send + 'static,
) -> (PaperGateway, PaperFeed, JoinHandle<SimVenue>) {
    let (posts, inbox) = channel();
    let feed = PaperFeed { venue: posts.clone(), core: market };
    let sim = SimVenue::new(venue, fees);
    let desk = Counter { venue, sim, answer_ns, core: events, leaving: VecDeque::new() };
    let thread = std::thread::spawn(move || desk.serve(&inbox, clock));
    (PaperGateway(posts), feed, thread)
}

struct Counter {
    venue: Venue,
    sim: SimVenue,
    answer_ns: i64,
    core: EventSender<Input>,
    /// Messages in transit. All delays are equal, so they arrive in the order they were added.
    leaving: VecDeque<(TsNs, VenueEvent)>,
}

impl Counter {
    fn serve(mut self, inbox: &Receiver<Post>, clock: impl Fn() -> TsNs) -> SimVenue {
        loop {
            let now = clock();
            let said = self.sim.on_time(now);
            self.say(now, said);
            while self.leaving.front().is_some_and(|(at, _)| *at <= now) {
                let Some((_, event)) = self.leaving.pop_front() else { break };
                // The exchange thread keeps running even if the core is gone.
                let _ = self.core.send(Input::Venue(self.venue, event));
            }
            let next =
                self.leaving.front().map(|(at, _)| *at).into_iter().chain(self.sim.next_deadline()).min();
            let post = match next {
                None => inbox.recv().map_err(|_| RecvTimeoutError::Disconnected),
                Some(at) => inbox.recv_timeout(Duration::from_nanos(at.since(clock()).max(0) as u64)),
            };
            let now = clock();
            let said = match post {
                Ok(Post::Request(request)) => self.sim.request(now, request),
                Ok(Post::Market(record)) => self.sim.market(now, &record),
                Ok(Post::QuotesMissing(symbol)) => {
                    self.sim.quotes_missing(&symbol, TsNs(i64::MAX));
                    continue;
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return self.sim,
            };
            self.say(now, said);
        }
    }

    fn say(&mut self, now: TsNs, said: Said) {
        let at = now.plus_ns(self.answer_ns);
        self.leaving.extend(said.answer.into_iter().chain(said.stream).map(|event| (at, event)));
    }
}
