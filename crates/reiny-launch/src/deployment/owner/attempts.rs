//! When the owner starts a module again, and when it stops doing so.

use super::Duration;

/// Waits after the first and the second consecutive failed start.
const FAILED_START_DELAYS: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(8)];
/// Consecutive failed starts after which a module is no longer restarted.
pub(super) const FAILED_START_LIMIT: usize = FAILED_START_DELAYS.len() + 1;

/// The restarts of one module since `apply`, a stable run, or the start of the owner.
#[derive(Clone, Copy, Default)]
pub(super) struct Attempts {
    /// Restarts scheduled so far; doubles the delay after a crash.
    backoff_exponent: u32,
    /// Starts in a row that ended before an accepted readiness report.
    failed_starts: usize,
}

impl Attempts {
    pub(super) fn report_accepted(&mut self) {
        self.failed_starts = 0;
    }

    /// The wait before restarting a module that ended after an accepted report.
    pub(super) fn delay_after_crash(&mut self) -> Duration {
        let delay = Duration::from_millis(200 << self.backoff_exponent.min(7));
        self.advance_backoff();
        delay
    }

    /// The wait before restarting a module whose start failed, or `None` to give up.
    pub(super) fn delay_after_failed_start(&mut self) -> Option<Duration> {
        let delay = FAILED_START_DELAYS.get(self.failed_starts).copied();
        self.failed_starts = self.failed_starts.saturating_add(1);
        self.advance_backoff();
        delay
    }

    fn advance_backoff(&mut self) {
        self.backoff_exponent = self.backoff_exponent.saturating_add(1);
    }
}
