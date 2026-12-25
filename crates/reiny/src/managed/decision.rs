//! What is done about a withdrawal of readiness, decided from one small state. Nothing here
//! reads a clock or touches a file: every event comes with the time it happened.

use std::time::Duration;

/// How long after a withdrawal the program is asked to stop, if its mark does not stand.
const ASK: Duration = Duration::from_secs(2);
/// How long after a withdrawal the module is ended, if its mark does not stand then either.
const END: Duration = Duration::from_secs(4);
/// How long the owner takes at the most to stop a module that it finds marked: its grace, the
/// grace of the stop, and a second.
const OWNER_STOP: Duration = Duration::from_secs(5);
/// How long the last try to mark may hold up the end; a disk that is back needs far less.
const LAST_TRY: Duration = Duration::from_millis(100);
/// How long a `ready` whose report has taken the place of a mark has to announce itself.
const REPORT: Duration = Duration::from_secs(2);

/// The contexts of this process under one mark.
#[derive(Clone, Default, PartialEq, Eq, Hash, Debug)]
pub(super) struct State {
    /// How many are ready: the owner sees the module ready while one of them is.
    ready: usize,
    /// Since when nobody is, after one has withdrawn.
    since: Option<Duration>,
    /// The mark, as far as the file thread has told of it: it stands; or so many writes of it
    /// are unanswered; or the last one failed.
    standing: bool,
    unanswered: usize,
    failed: bool,
    /// Until when the report of a `ready` under way stands in for the mark it removed.
    replaced_until: Option<Duration>,
    stage: Stage,
    last_try: Option<Duration>,
    /// How many calls of `ready` have handed a report over and not returned.
    in_ready: usize,
}

/// How far the module has gone towards its own end.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash, Debug)]
enum Stage {
    #[default]
    Waiting,
    /// The program has been asked to stop.
    Asked,
    Ended,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Event {
    /// A `ready` hands its first report over.
    HandedOver,
    /// A `ready` has announced itself.
    Announced,
    /// A context that was ready has let go.
    Withdrawn,
    /// A port has gone while a `ready` was writing its report.
    Unannounced,
    /// A report has removed the marks, on its way to be written.
    ReportRemovedMarks,
    /// A `ready` has returned without announcing itself.
    GivenUp,
    Written,
    NotWritten,
    Removed,
    /// Nothing but time.
    Tick,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Step {
    Nothing,
    /// Queue the writing of the mark.
    Write,
    /// Queue the removal of the mark: a report newer than it is beside it.
    Remove,
    /// Ask the program to stop.
    Ask,
    /// End the process.
    End,
}

impl State {
    /// Take in `event`, and say what is to be done. Call with [`Event::Tick`] until there is
    /// nothing left to do.
    pub(super) fn step(&mut self, event: Event, now: Duration) -> Step {
        match event {
            Event::Announced => {
                *self = Self {
                    ready: self.ready + 1,
                    in_ready: self.in_ready.saturating_sub(1),
                    standing: self.standing,
                    unanswered: self.unanswered,
                    ..Self::default()
                };
                if self.standing || self.unanswered > 0 {
                    return Step::Remove;
                }
            }
            // The mark is written at once, also while another context is ready.
            Event::Withdrawn | Event::Unannounced => {
                if event == Event::Withdrawn {
                    self.ready = self.ready.saturating_sub(1);
                }
                if self.ready == 0 {
                    self.since.get_or_insert(now);
                    self.replaced_until = None;
                }
                return self.write();
            }
            // A report that has only been handed over cancels nothing. One that takes the
            // place of a mark that stood has a limit to make somebody ready.
            Event::ReportRemovedMarks if self.standing => {
                self.standing = false;
                self.failed = false;
                if self.since.is_some() {
                    self.replaced_until = Some(now + REPORT);
                }
            }
            Event::HandedOver => self.in_ready += 1,
            Event::GivenUp => {
                self.in_ready = self.in_ready.saturating_sub(1);
                self.replaced_until = self.replaced_until.map(|_| now);
            }
            Event::Written => {
                self.unanswered = self.unanswered.saturating_sub(1);
                self.standing = true;
            }
            Event::NotWritten => {
                self.unanswered = self.unanswered.saturating_sub(1);
                self.failed = true;
            }
            Event::Removed => self.standing = false,
            Event::ReportRemovedMarks | Event::Tick => {}
        }
        self.decide(now)
    }

    fn decide(&mut self, now: Duration) -> Step {
        // While anyone is ready there is no `since`.
        if self.stage == Stage::Ended {
            return Step::Nothing;
        }
        if self.replaced_until.is_some_and(|until| now >= until) {
            // Nobody came of it: withdrawn anew, from now.
            self.replaced_until = None;
            self.since = Some(now);
            self.last_try = None;
        }
        let Some(since) = self.since else {
            return Step::Nothing;
        };
        if self.replaced_until.is_some() {
            return Step::Nothing;
        }
        let waited = now.saturating_sub(since);
        if self.standing {
            // The owner's to act on; ended here only if the program had already been asked.
            if self.stage == Stage::Asked && waited >= END + OWNER_STOP {
                return self.end();
            }
            return Step::Nothing;
        }
        if self.unanswered == 0 && !self.failed {
            return self.write();
        }
        if self.stage == Stage::Waiting {
            // While a `ready` is under way the request waits, as the disk may only be slow and
            // asking would not give the program any time. The end does not wait.
            if waited < ASK || (self.in_ready > 0 && waited < END) {
                return Step::Nothing;
            }
            self.stage = Stage::Asked;
            return Step::Ask;
        }
        if waited < END {
            return Step::Nothing;
        }
        match self.last_try {
            None => {
                self.last_try = Some(now);
                if self.unanswered > 0 {
                    return Step::Nothing;
                }
                self.write()
            }
            Some(tried) if now >= tried + LAST_TRY => self.end(),
            Some(_) => Step::Nothing,
        }
    }

    fn write(&mut self) -> Step {
        self.unanswered += 1;
        self.failed = false;
        Step::Write
    }

    fn end(&mut self) -> Step {
        self.stage = Stage::Ended;
        Step::End
    }

    /// Whether time alone changes nothing any more.
    pub(super) fn idle(&self) -> bool {
        self.stage == Stage::Ended
            || self.since.is_none()
            || (self.standing && self.stage == Stage::Waiting && self.replaced_until.is_none())
    }

    /// Whether nobody is ready after one has withdrawn.
    pub(super) fn is_withdrawn(&self) -> bool {
        self.ready == 0 && self.since.is_some()
    }
}
