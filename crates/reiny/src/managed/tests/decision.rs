//! Every order in which two contexts and one disk can do things, against the two sentences
//! that matter. No clock, no thread, no file.

use std::collections::HashMap;
use std::time::Duration;

use super::super::decision::{Event, State, Step};

/// Past this nothing new happens: every deadline that can be set by then has passed.
const HORIZON: u32 = 12;
/// How many seconds a module that nobody is ready in may stand without a mark.
const LIMIT: u32 = 7;
/// How often each context calls `ready`.
const ATTEMPTS: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Context {
    Idle,
    /// In `ready`, its report on the way to the disk.
    Writing,
    /// In `ready`, its report written.
    Written,
    Ready,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Job {
    /// Of which context, and of which of its calls.
    Report(usize, u8),
    /// Whether somebody has announced itself since it was asked for.
    Mark(bool),
    Remove,
}

#[derive(Clone, PartialEq, Eq, Hash)]
#[allow(clippy::struct_excessive_bools)] // independent facts that the model keeps
struct World {
    state: State,
    queue: Vec<Job>,
    contexts: [Context; 2],
    attempts: [u8; 2],
    /// A mark on the disk, and whether it is older than the report of one who is ready.
    mark: Option<bool>,
    remove_failed: bool,
    seconds: u32,
    unmarked_for: u32,
    ended: bool,
    /// Whether a port or a context that was ready, or becoming so, has gone.
    withdrew: bool,
    /// Whether one has gone since anyone last became ready. The model's own record, so that
    /// sentence (b) does not take the state's word for it.
    withdrawn: bool,
    /// Whether the program has been asked to stop since then.
    asked: bool,
    /// Whether a mark has stood since then.
    marked_since: bool,
    /// Seconds for which nobody has been ready and no mark has stood since the withdrawal, and
    /// of those the last during which nobody was in `ready` either.
    never_marked_for: u32,
    idle_unmarked_for: u32,
    /// No thread can be started to write a mark.
    no_threads: bool,
}

/// How the disk answers the job at the head; no answer at all is a disk that hangs.
#[derive(Clone, Copy, Debug)]
enum Answer {
    Done,
    Failed,
    /// A report that removed the marks and could not be written after that.
    FailedAfterRemoving,
}

#[derive(Clone, Copy, Debug)]
enum Move {
    Ready(usize),
    Disk(Answer),
    Announce(usize),
    /// `declare_alive` fails.
    Fail(usize),
    /// A port or the context goes.
    Drop(usize),
    Second,
    /// From now on no mark can even be asked for.
    LoseThreads,
}

impl World {
    fn now(&self) -> Duration {
        Duration::from_secs(self.seconds.into())
    }

    fn anyone_ready(&self) -> bool {
        self.contexts.contains(&Context::Ready)
    }

    /// Somebody has withdrawn and nobody is ready.
    fn unready(&self) -> bool {
        self.withdrawn && !self.anyone_ready()
    }

    fn tell(&mut self, event: Event) {
        let now = self.now();
        let mut step = self.state.step(event, now);
        while step != Step::Nothing {
            assert!(
                self.withdrew,
                "(c) {step:?} without a withdrawal, as on a healthy first `ready` that hangs"
            );
            match step {
                // As `unmarked::perform` does.
                Step::Write if self.no_threads => {
                    step = self.state.step(Event::NotWritten, now);
                    continue;
                }
                Step::Write => self.queue.push(Job::Mark(false)),
                Step::Remove => self.queue.push(Job::Remove),
                Step::End => {
                    assert!(!self.anyone_ready(), "(a) ended while a context is ready");
                    // A mark that stands leaves a module that was not asked to the owner.
                    assert!(
                        self.asked || self.mark.is_none(),
                        "(d) ended with its mark written, and never asked"
                    );
                    self.ended = true;
                }
                Step::Ask => self.asked = true,
                Step::Nothing => {}
            }
            step = self.state.step(Event::Tick, now);
        }
    }

    fn moves(&self) -> Vec<Move> {
        let mut moves = Vec::new();
        if self.ended {
            return moves;
        }
        for (index, context) in self.contexts.into_iter().enumerate() {
            match context {
                Context::Idle if self.attempts[index] < ATTEMPTS => moves.push(Move::Ready(index)),
                Context::Idle => {}
                Context::Written => {
                    moves.extend([Move::Announce(index), Move::Fail(index), Move::Drop(index)]);
                }
                Context::Writing | Context::Ready => moves.push(Move::Drop(index)),
            }
        }
        match self.queue.first() {
            Some(Job::Report(..)) => moves.extend(
                [Answer::Done, Answer::Failed, Answer::FailedAfterRemoving].map(Move::Disk),
            ),
            Some(_) => moves.extend([Answer::Done, Answer::Failed].map(Move::Disk)),
            None => {}
        }
        if self.seconds < HORIZON {
            moves.push(Move::Second);
        }
        if !self.no_threads && self.seconds == 0 {
            moves.push(Move::LoseThreads);
        }
        moves
    }

    fn after(&self, step: Move) -> Self {
        let mut world = self.clone();
        match step {
            Move::Ready(index) => {
                world.attempts[index] += 1;
                world.contexts[index] = Context::Writing;
                world.queue.push(Job::Report(index, world.attempts[index]));
                world.tell(Event::HandedOver);
            }
            Move::Disk(answer) => world.disk(answer),
            Move::Announce(index) => {
                world.contexts[index] = Context::Ready;
                world.withdrawn = false;
                world.asked = false;
                world.marked_since = false;
                world.mark = world.mark.map(|_| true);
                for job in &mut world.queue {
                    if let Job::Mark(stale) = job {
                        *stale = true;
                    }
                }
                world.tell(Event::Announced);
            }
            Move::Fail(index) => {
                world.contexts[index] = Context::Idle;
                world.tell(Event::GivenUp);
            }
            Move::Drop(index) => {
                let was = std::mem::replace(&mut world.contexts[index], Context::Idle);
                world.withdrew = true;
                world.withdrawn = true;
                if was == Context::Ready {
                    world.tell(Event::Withdrawn);
                } else {
                    world.tell(Event::Unannounced);
                    world.tell(Event::GivenUp);
                }
            }
            Move::LoseThreads => world.no_threads = true,
            Move::Second => {
                world.seconds += 1;
                // As in reality, time is looked at only while the state is not idle.
                if !world.state.idle() {
                    world.tell(Event::Tick);
                }
                let unmarked = world.unready() && world.mark.is_none() && !world.ended;
                if unmarked && !world.marked_since {
                    world.never_marked_for += 1;
                    let in_ready = world.contexts.iter().any(|it| *it != Context::Idle);
                    world.idle_unmarked_for = if in_ready {
                        0
                    } else {
                        world.idle_unmarked_for + 1
                    };
                }
                world.unmarked_for = if unmarked { world.unmarked_for + 1 } else { 0 };
            }
        }
        if world.mark.is_some() {
            world.marked_since = true;
        }
        if !world.unready() || world.mark.is_some() {
            world.unmarked_for = 0;
            world.never_marked_for = 0;
            world.idle_unmarked_for = 0;
        }
        world
    }

    fn disk(&mut self, answer: Answer) {
        match self.queue.remove(0) {
            Job::Report(index, attempt) => {
                // A port dropped meanwhile has ended this `ready`; the job runs all the same.
                let waiting =
                    self.contexts[index] == Context::Writing && self.attempts[index] == attempt;
                if !matches!(answer, Answer::Failed) {
                    self.mark = None;
                    self.tell(Event::ReportRemovedMarks);
                }
                if waiting && matches!(answer, Answer::Done) {
                    self.contexts[index] = Context::Written;
                } else if waiting {
                    self.contexts[index] = Context::Idle;
                    self.tell(Event::GivenUp);
                }
            }
            Job::Mark(stale) if matches!(answer, Answer::Done) => {
                self.mark = Some(stale || self.mark == Some(true));
                self.tell(Event::Written);
            }
            Job::Mark(_) => self.tell(Event::NotWritten),
            Job::Remove if matches!(answer, Answer::Done) => {
                self.mark = None;
                self.tell(Event::Removed);
            }
            Job::Remove => self.remove_failed = true,
        }
    }

    fn check(&self, path: &[Move]) {
        if self.anyone_ready() && self.mark == Some(true) {
            assert!(
                self.remove_failed || self.queue.contains(&Job::Remove),
                "(a) a mark stays beside a newer report: {path:?}"
            );
        }
        assert!(
            self.idle_unmarked_for < 3 || self.asked || self.ended,
            "(e) nobody is in `ready`, and not asked after 2 s: {path:?}"
        );
        assert!(
            self.never_marked_for < 6 || self.ended,
            "(f) a `ready` that hangs has put off the end: {path:?}"
        );
        assert!(
            self.unmarked_for <= LIMIT,
            "(b) nobody is ready, and neither marked nor ended: {path:?}"
        );
    }
}

/// The number of orders that go on from `world`, each of them checked.
fn orders(world: &World, seen: &mut HashMap<World, u128>, path: &mut Vec<Move>) -> u128 {
    if let Some(known) = seen.get(world) {
        return *known;
    }
    world.check(path);
    let mut total = 0;
    for step in world.moves() {
        path.push(step);
        total = u128::saturating_add(total, orders(&world.after(step), seen, path));
        path.pop();
    }
    let total = total.max(1);
    seen.insert(world.clone(), total);
    total
}

#[test]
fn no_order_of_events_ends_a_ready_module_or_leaves_an_unready_one() {
    let world = World {
        state: State::default(),
        queue: Vec::new(),
        contexts: [Context::Idle; 2],
        attempts: [0; 2],
        mark: None,
        remove_failed: false,
        seconds: 0,
        unmarked_for: 0,
        ended: false,
        withdrew: false,
        withdrawn: false,
        asked: false,
        marked_since: false,
        never_marked_for: 0,
        idle_unmarked_for: 0,
        no_threads: false,
    };
    let mut seen = HashMap::new();

    let total = orders(&world, &mut seen, &mut Vec::new());

    println!("{total} orders through {} states", seen.len());
    assert!(seen.len() > 10_000, "{}", seen.len());
}
