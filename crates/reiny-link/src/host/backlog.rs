//! What the driver holds while the consumer of [`Host::recv`](super::Host::recv) is behind, so that
//! it never has to wait for the consumer: it keeps reading, sending and pinging. It also counts the
//! peer's sessions: a request of one that has ended is not handed out.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::HostEvent;

/// Data events kept. With the channel in front that is about 1280 messages of slack (a second or so
/// of a 1 kHz output) in at most about 4 MiB of 4 KiB frames. It is far more than the 64 endpoints a
/// peer can declare, so the newest value of each always has room.
const DATA_LIMIT: usize = 1024;
/// Requests kept. A host-sized `Link` has 64 slots for open calls, so such a peer waits for no more;
/// what arrives beyond that follows calls it has given up.
const REQUEST_LIMIT: usize = 64;
/// Losses are logged at most once per this interval.
const LOG_INTERVAL: Duration = Duration::from_secs(5);

pub(super) struct Backlog {
    events: VecDeque<HostEvent>,
    /// How many data events of each endpoint wait, and how many in all.
    waiting: HashMap<u32, usize>,
    data: usize,
    data_limit: usize,
    requests: usize,
    /// Data events dropped so far.
    dropped: u64,
    /// Requests refused so far.
    refused: u64,
    /// How many of the two a log line has counted, and when it was written.
    logged: u64,
    logged_at: Option<Instant>,
    /// The number of the peer's current session, shared with the [`Host`](super::Host).
    session: Arc<AtomicU64>,
}

impl Default for Backlog {
    fn default() -> Self {
        Self {
            events: VecDeque::new(),
            waiting: HashMap::new(),
            data: 0,
            data_limit: DATA_LIMIT,
            requests: 0,
            dropped: 0,
            refused: 0,
            logged: 0,
            logged_at: None,
            session: Arc::default(),
        }
    }
}

fn is_lifecycle(event: &HostEvent) -> bool {
    matches!(event, HostEvent::Connected { .. } | HostEvent::Disconnected)
}

impl Backlog {
    pub(super) fn new(session: Arc<AtomicU64>) -> Self {
        let mut backlog = Self::default();
        backlog.session = session;
        backlog
    }

    pub(super) fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// The session that every request still held belongs to.
    pub(super) fn session(&self) -> u64 {
        self.session.load(Ordering::Acquire)
    }

    /// The peer's session is over, or a new one begins: nothing asked before is served.
    pub(super) fn end_session(&mut self) {
        self.session.fetch_add(1, Ordering::Release);
        if self.requests > 0 {
            tracing::warn!(
                requests = self.requests,
                "link: requests of the peer's ended session are discarded"
            );
            self.events
                .retain(|e| !matches!(e, HostEvent::Request { .. }));
            self.requests = 0;
        }
    }

    /// Log the losses no line has counted yet, unless a line was written a moment ago.
    pub(super) fn report(&mut self) {
        if self.logged_at.is_none_or(|at| at.elapsed() >= LOG_INTERVAL) {
            self.log();
        }
    }

    fn log(&mut self) {
        let lost = self.dropped + self.refused;
        if lost != self.logged {
            tracing::warn!(
                dropped_data = self.dropped,
                refused_requests = self.refused,
                "link: events are not being taken as fast as they arrive"
            );
            self.logged = lost;
            self.logged_at = Some(Instant::now());
        }
    }

    /// Queue `event`. A request that does not fit comes back as `(hash, seq)` to be refused.
    pub(super) fn push(&mut self, event: HostEvent) -> Option<(u32, u8)> {
        match &event {
            HostEvent::Data { hash, .. } => {
                if self.data == self.data_limit {
                    self.make_room(*hash);
                }
                *self.waiting.entry(*hash).or_default() += 1;
                self.data += 1;
            }
            HostEvent::Request { hash, seq, .. } => {
                if self.requests == REQUEST_LIMIT {
                    self.refused += 1;
                    return Some((*hash, *seq));
                }
                self.requests += 1;
            }
            HostEvent::Connected { .. } | HostEvent::Disconnected => self.end_session(),
        }
        self.events.push_back(event);
        self.join(self.events.len() - 1);
        None
    }

    pub(super) fn pop(&mut self) -> Option<HostEvent> {
        let event = self.events.pop_front()?;
        match event {
            HostEvent::Data { hash, .. } => self.forget(hash),
            HostEvent::Request { .. } => self.requests -= 1,
            HostEvent::Connected { .. } | HostEvent::Disconnected => {}
        }
        Some(event)
    }

    /// One data event of `hash` no longer waits.
    fn forget(&mut self, hash: u32) {
        self.data -= 1;
        if let Some(count) = self.waiting.get_mut(&hash) {
            *count -= 1;
            if *count == 0 {
                self.waiting.remove(&hash);
            }
        }
    }

    /// Drop the oldest data of the endpoint with the most waiting, `incoming` counted, so that no
    /// endpoint loses its newest value. Only when more endpoints than the limit wait with one each
    /// (peers that came one after another with different ports) does the oldest of all go.
    fn make_room(&mut self, incoming: u32) {
        let count = |hash: u32| {
            self.waiting.get(&hash).copied().unwrap_or(0) + usize::from(hash == incoming)
        };
        let most = self.waiting.keys().map(|&h| count(h)).max().unwrap_or(0);
        let position = self.events.iter().position(
            |e| matches!(e, HostEvent::Data { hash, .. } if most < 2 || count(*hash) == most),
        );
        if let Some(position) = position
            && let Some(HostEvent::Data { hash, .. }) = self.events.remove(position)
        {
            self.forget(hash);
            self.dropped += 1;
            self.join(position);
        }
    }

    /// `at` and the event before it have just become neighbours. A session that carried nothing is
    /// folded away, so that a flapping link does not grow the queue without limit.
    fn join(&mut self, mut at: usize) {
        while at > 0 && at < self.events.len() {
            let (before, after) = (&self.events[at - 1], &self.events[at]);
            if !is_lifecycle(before) || !is_lifecycle(after) {
                return;
            }
            match (before, after) {
                // Only the latest Hello matters.
                (HostEvent::Connected { .. }, HostEvent::Connected { .. }) => {
                    self.events.remove(at - 1);
                    at -= 1;
                }
                (HostEvent::Disconnected, HostEvent::Disconnected) => {
                    self.events.remove(at);
                }
                // Disconnected, Connected, Disconnected is one disconnection.
                (HostEvent::Connected { .. }, HostEvent::Disconnected)
                    if at > 1 && self.events[at - 2] == HostEvent::Disconnected =>
                {
                    self.events.remove(at);
                    self.events.remove(at - 1);
                    at -= 1;
                }
                _ => return,
            }
        }
    }
}

/// The driver is ending (or was aborted): the totals go out now.
impl Drop for Backlog {
    fn drop(&mut self) {
        self.log();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // tests may fail by panicking
mod tests {
    use super::*;

    fn connected(id: &str) -> HostEvent {
        HostEvent::Connected {
            id: id.into(),
            types: vec![],
        }
    }

    fn data(hash: u32, seq: u8) -> HostEvent {
        HostEvent::Data {
            hash,
            name: String::new(),
            namespace: String::new(),
            port: String::new(),
            schema: 0,
            seq,
            payload: vec![],
        }
    }

    fn drain(backlog: &mut Backlog) -> Vec<HostEvent> {
        std::iter::from_fn(|| backlog.pop()).collect()
    }

    #[test]
    fn a_flapping_link_without_data_does_not_grow_the_queue() {
        let mut backlog = Backlog::default();
        backlog.push(data(1, 0));
        for _ in 0..1000 {
            backlog.push(HostEvent::Disconnected);
            backlog.push(connected("a"));
            backlog.push(connected("b"));
        }
        assert_eq!(
            drain(&mut backlog),
            [data(1, 0), HostEvent::Disconnected, connected("b")]
        );
    }

    #[test]
    fn a_session_emptied_by_dropping_is_folded() {
        let mut backlog = Backlog::default();
        backlog.push(HostEvent::Disconnected);
        backlog.push(connected("a"));
        backlog.push(data(2, 0));
        backlog.push(HostEvent::Disconnected);
        backlog.push(connected("b"));
        for seq in 0..DATA_LIMIT {
            backlog.push(data(2, u8::try_from(seq % 256).unwrap_or(0)));
        }
        assert_eq!(backlog.dropped, 1, "the one of the first session");
        assert_eq!(backlog.pop(), Some(HostEvent::Disconnected));
        assert_eq!(backlog.pop(), Some(connected("b")));
        assert_eq!(drain(&mut backlog).len(), DATA_LIMIT);
    }

    #[test]
    fn the_only_value_of_an_endpoint_is_not_dropped_for_a_new_endpoint() {
        let mut backlog = Backlog::default();
        backlog.push(data(2, 0)); // sent once, and now the oldest of all
        for _ in 0..DATA_LIMIT {
            backlog.push(data(1, 0));
        }
        backlog.push(data(3, 0));
        let left = drain(&mut backlog);
        assert_eq!(left.len(), DATA_LIMIT);
        assert_eq!(left.first(), Some(&data(2, 0)));
    }

    fn request(seq: u8) -> HostEvent {
        HostEvent::Request {
            hash: 3,
            name: String::new(),
            namespace: String::new(),
            port: String::new(),
            schema: 0,
            seq,
            payload: vec![],
        }
    }

    #[test]
    fn requests_of_an_ended_session_are_discarded() {
        for end in [HostEvent::Disconnected, connected("a")] {
            let mut backlog = Backlog::default();
            backlog.push(data(1, 0));
            backlog.push(request(1));
            backlog.push(data(1, 1));
            let before = backlog.session();
            backlog.push(end.clone());
            assert_ne!(backlog.session(), before);
            backlog.push(request(2));
            assert_eq!(
                drain(&mut backlog),
                [data(1, 0), data(1, 1), end, request(2)]
            );
        }
    }

    /// Endpoint and number of a data event made by [`numbered`].
    fn number_of(event: &HostEvent) -> Option<(u32, u32)> {
        let HostEvent::Data { hash, payload, .. } = event else {
            return None;
        };
        Some((
            *hash,
            u32::from_le_bytes(payload.as_slice().try_into().ok()?),
        ))
    }

    fn numbered(hash: u32, number: u32) -> HostEvent {
        let mut event = data(hash, 0);
        if let HostEvent::Data { payload, .. } = &mut event {
            payload.extend(number.to_le_bytes());
        }
        event
    }

    /// Random pushes and pops, with one endpoint far busier than the rest: the last value of every
    /// endpoint comes out, each endpoint's values stay in order, and the queue stays bounded.
    #[test]
    fn every_endpoint_keeps_its_newest_value_and_its_order() {
        for seed in 1..=400_u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut random = move |below: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % below
            };
            let limit = 2 + usize::try_from(random(12)).unwrap();
            let endpoints = 1 + random(limit as u64);
            let mut backlog = Backlog::default();
            backlog.data_limit = limit;
            let mut sent = HashMap::<u32, u32>::new();
            let mut got = HashMap::<u32, u32>::new();
            let mut take = |event: HostEvent| {
                if let Some((hash, number)) = number_of(&event) {
                    let last = got.insert(hash, number);
                    assert!(last.is_none_or(|last| last < number), "seed {seed}: order");
                }
            };
            for number in 0..600 {
                match random(100) {
                    0..70 => {
                        let hash = if random(10) < 7 { 0 } else { random(endpoints) };
                        let hash = u32::try_from(hash).unwrap();
                        sent.insert(hash, number);
                        backlog.push(numbered(hash, number));
                    }
                    70..85 => backlog.pop().into_iter().for_each(&mut take),
                    85..94 => drop(backlog.push(request(0))),
                    94..97 => drop(backlog.push(HostEvent::Disconnected)),
                    _ => drop(backlog.push(connected("a"))),
                }
                assert!(backlog.data <= limit, "seed {seed}: unbounded data");
                // At most two lifecycle events between two others.
                let bound = 3 * (limit + REQUEST_LIMIT) + 2;
                assert!(backlog.events.len() <= bound, "seed {seed}: unbounded");
            }
            std::iter::from_fn(|| backlog.pop()).for_each(&mut take);
            assert_eq!(got, sent, "seed {seed}: a newest value was dropped");
        }
    }

    /// Endpoints of peers that came one after another can outnumber the limit: then the oldest
    /// goes, and the queue still does not grow.
    #[test]
    fn more_endpoints_than_the_limit_lose_the_oldest() {
        let mut backlog = Backlog::default();
        backlog.data_limit = 4;
        for hash in 0..10 {
            backlog.push(numbered(hash, hash));
        }
        let left: Vec<_> = drain(&mut backlog).iter().filter_map(number_of).collect();
        assert_eq!(left, [(6, 6), (7, 7), (8, 8), (9, 9)]);
    }

    #[test]
    fn requests_beyond_the_limit_are_refused_and_taken_again_after_a_pop() {
        let mut backlog = Backlog::default();
        for seq in 0..REQUEST_LIMIT {
            assert_eq!(backlog.push(request(u8::try_from(seq).unwrap_or(0))), None);
        }
        assert_eq!(backlog.push(request(200)), Some((3, 200)));
        assert_eq!(backlog.refused, 1);
        backlog.pop();
        assert_eq!(backlog.push(request(201)), None);
    }
}
