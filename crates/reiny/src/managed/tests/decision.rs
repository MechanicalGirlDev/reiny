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
    /// The end has been decided and not yet carried out.
    end_pending: bool,
    /// Whether a port or a context that was ready, or becoming so, has gone.
    withdrew: bool,
    /// Whether one has gone since anyone last became ready. The model's own record, so that
    /// sentence (b) does not take the state's word for it.
    withdrawn: bool,
    /// When the program was first asked to stop since then.
    asked_at: Option<u32>,
    /// Whether a mark has stood since then.
    marked_since: bool,
    /// Seconds for which nobody has been ready and no mark has stood since the withdrawal.
    never_marked_for: u32,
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
    /// The end that was decided is carried out.
    Exit,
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
        let mut state = std::mem::take(&mut self.state);
        state.drive(event, now, |step| {
            assert!(
                self.withdrew,
                "(c) {step:?} without a withdrawal, as on a healthy first `ready` that hangs"
            );
            match step {
                Step::Write if self.no_threads => return false,
                Step::Write => self.queue.push(Job::Mark(false)),
                Step::Remove => self.queue.push(Job::Remove),
                Step::Ask => {
                    self.asked_at.get_or_insert(self.seconds);
                }
                Step::End => self.end_pending = true,
                Step::Nothing => {}
            }
            true
        });
        self.state = state;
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
        if self.end_pending {
            moves.push(Move::Exit);
        }
        // Carried out at once in reality: time does not pass first, other events may.
        if self.seconds < HORIZON && !self.end_pending {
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
            }
            Move::Disk(answer) => world.disk(answer),
            Move::Announce(index) => {
                world.contexts[index] = Context::Ready;
                world.withdrawn = false;
                world.asked_at = None;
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
            Move::Exit => {
                world.end_pending = false;
                if world.state.still_ends() {
                    assert!(!world.anyone_ready(), "(a) ended while a context is ready");
                    assert!(
                        world.asked_at.is_some_and(|at| world.seconds >= at + 2),
                        "(d) ended at {}s, asked at {:?}",
                        world.seconds,
                        world.asked_at
                    );
                    world.ended = true;
                }
            }
            Move::Second => {
                world.seconds += 1;
                // As in reality, time is looked at only while the state is not idle.
                if !world.state.idle() {
                    world.tell(Event::Tick);
                }
                let unmarked = world.unready() && world.mark.is_none() && !world.ended;
                if unmarked && !world.marked_since {
                    world.never_marked_for += 1;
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
        let writes = self.queue.iter().filter(|job| matches!(job, Job::Mark(_)));
        assert_eq!(
            self.state.unanswered(),
            writes.count(),
            "(g) the state waits for a write that is not on its way: {path:?}"
        );
        if self.anyone_ready() && self.mark == Some(true) {
            assert!(
                self.remove_failed || self.queue.contains(&Job::Remove),
                "(a) a mark stays beside a newer report: {path:?}"
            );
        }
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
        end_pending: false,
        withdrew: false,
        withdrawn: false,
        asked_at: None,
        marked_since: false,
        never_marked_for: 0,
        no_threads: false,
    };
    let mut seen = HashMap::new();

    let total = orders(&world, &mut seen, &mut Vec::new());

    println!("{total} orders through {} states", seen.len());
    assert!(seen.len() > 10_000, "{}", seen.len());
}
