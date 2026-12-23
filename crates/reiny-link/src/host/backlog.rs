//! What the driver holds while the consumer of [`Host::recv`](super::Host::recv) is behind, so that
//! it never has to wait for the consumer: it keeps reading, sending and pinging.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::HostEvent;

/// Data events kept. Beyond this the oldest is dropped: of the same endpoint if one is waiting, so
/// that a fast output does not push out a slow one.
const DATA_LIMIT: usize = 1024;
/// Requests kept. Beyond this a new one is refused.
const REQUEST_LIMIT: usize = 64;
/// Losses are logged at most once per this interval.
const LOG_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct Backlog {
    events: VecDeque<HostEvent>,
    data: usize,
    requests: usize,
    /// Data events dropped so far.
    dropped: u64,
    /// Requests refused so far.
    refused: u64,
    /// How many of the two a log line has counted, and when it was written.
    logged: u64,
    logged_at: Option<Instant>,
}

fn is_lifecycle(event: &HostEvent) -> bool {
    matches!(event, HostEvent::Connected { .. } | HostEvent::Disconnected)
}

impl Backlog {
    pub(super) fn is_empty(&self) -> bool {
        self.events.is_empty()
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
                if self.data == DATA_LIMIT {
                    self.drop_data(*hash);
                }
                self.data += 1;
            }
            HostEvent::Request { hash, seq, .. } => {
                if self.requests == REQUEST_LIMIT {
                    self.refused += 1;
                    return Some((*hash, *seq));
                }
                self.requests += 1;
            }
            HostEvent::Connected { .. } | HostEvent::Disconnected => {}
        }
        self.events.push_back(event);
        self.join(self.events.len() - 1);
        None
    }

    pub(super) fn pop(&mut self) -> Option<HostEvent> {
        let event = self.events.pop_front()?;
        match event {
            HostEvent::Data { .. } => self.data -= 1,
            HostEvent::Request { .. } => self.requests -= 1,
            HostEvent::Connected { .. } | HostEvent::Disconnected => {}
        }
        Some(event)
    }

    fn drop_data(&mut self, of: u32) {
        let position = self
            .events
            .iter()
            .position(|e| matches!(e, HostEvent::Data { hash, .. } if *hash == of))
            .or_else(|| {
                self.events
                    .iter()
                    .position(|e| matches!(e, HostEvent::Data { .. }))
            });
        if let Some(position) = position {
            self.events.remove(position);
            self.data -= 1;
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
        backlog.push(data(1, 0));
        backlog.push(HostEvent::Disconnected);
        backlog.push(connected("b"));
        for seq in 1..DATA_LIMIT {
            backlog.push(data(2, u8::try_from(seq % 256).unwrap_or(0)));
        }
        backlog.push(data(3, 0)); // none of its own waits: the oldest of all goes
        assert_eq!(backlog.dropped, 1, "the one of hash 1");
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

    #[test]
    fn requests_beyond_the_limit_are_refused_and_taken_again_after_a_pop() {
        let request = |seq| HostEvent::Request {
            hash: 3,
            name: String::new(),
            namespace: String::new(),
            port: String::new(),
            schema: 0,
            seq,
            payload: vec![],
        };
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
