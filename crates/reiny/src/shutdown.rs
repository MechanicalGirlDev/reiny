//! Cooperative shutdown. A shared flag raised by Ctrl+C or by an explicit trigger.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::{Notify, watch};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HostedEvent {
    StopRequested,
    ReadinessLost,
    TransportClosed,
}

/// Synchronous revocation to run before publishing a hosted stop/loss event.
pub(crate) trait StopHook: Send + Sync {
    fn mark_stop(&self);
}

/// A cloneable shared shutdown signal.
#[derive(Clone, Default)]
pub(crate) struct Shutdown {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    flag: AtomicBool,
    transport_closed: AtomicBool,
    given_up: AtomicBool,
    /// The component that may not send yet, and whether its `run` has been admitted since.
    component: OnceLock<String>,
    running: AtomicBool,
    notify: Notify,
    hosted: Option<watch::Sender<Option<HostedEvent>>>,
    stop_hook: OnceLock<Arc<dyn StopHook>>,
}

impl Shutdown {
    /// A fresh, untriggered signal.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn hosted() -> Self {
        Self {
            inner: Arc::new(Inner {
                hosted: Some(watch::channel(None).0),
                ..Inner::default()
            }),
        }
    }

    /// Refuse [`Self::sending`] for the component `id` until [`Self::release_sends`].
    pub(crate) fn hold_sends(&self, id: &str) {
        let _ = self.inner.component.set(id.to_owned());
    }

    pub(crate) fn release_sends(&self) {
        self.inner.running.store(true, Ordering::SeqCst);
    }

    /// Whether `verb` (`send`, `call`, `reply`) may reach other components now.
    pub(crate) fn sending(&self, verb: &str) -> anyhow::Result<()> {
        match self.inner.component.get() {
            Some(id) if !self.inner.running.load(Ordering::SeqCst) => Err(anyhow::anyhow!(
                "component '{id}' cannot {verb} before run(), and nothing is queued for later: \
                 open the port in prepare() and {verb} from run()"
            )),
            _ => Ok(()),
        }
    }

    pub(crate) fn hosted_event(&self, event: HostedEvent) {
        if let Some(hook) = self.inner.stop_hook.get() {
            hook.mark_stop();
        }
        if let Some(sender) = &self.inner.hosted {
            sender.send_if_modified(|current| {
                if current.is_some() {
                    return false;
                }
                *current = Some(event);
                true
            });
        }
    }

    pub(crate) fn attach_step_gate(&self, hook: Arc<dyn StopHook>) {
        let _ = self.inner.stop_hook.set(hook);
        // Context opening can already have received a transport stop. Managed
        // activation follows this attachment.
        if (self.is_triggered()
            || self
                .inner
                .hosted
                .as_ref()
                .is_some_and(|events| events.borrow().is_some()))
            && let Some(hook) = self.inner.stop_hook.get()
        {
            hook.mark_stop();
        }
    }

    pub(crate) fn hosted_events(&self) -> watch::Receiver<Option<HostedEvent>> {
        match &self.inner.hosted {
            Some(sender) => sender.subscribe(),
            None => watch::channel(None).1,
        }
    }

    /// Request shutdown (idempotent).
    pub(crate) fn trigger(&self) {
        // Before the flag: who sees the flag can then look up what raised it.
        self.hosted_event(HostedEvent::StopRequested);
        self.inner.flag.store(true, Ordering::SeqCst);
        // Once more after it: a gate attached meanwhile can have seen neither the event nor
        // the flag.
        if let Some(hook) = self.inner.stop_hook.get() {
            hook.mark_stop();
        }
        self.inner.notify.notify_waiters();
    }

    /// The transport closed under the module. Said before [`close_transport`](Self::close_transport)
    /// lets anyone see a shutdown, so that nobody takes the end for a good one meanwhile.
    pub(crate) fn note_transport_closed(&self) {
        self.inner.transport_closed.store(true, Ordering::SeqCst);
    }

    /// The transport closed under the module: shut down, and remember why.
    pub(crate) fn close_transport(&self) {
        self.note_transport_closed();
        // Before `trigger`, which would report a requested stop: the first event stands.
        self.hosted_event(HostedEvent::TransportClosed);
        self.trigger();
    }

    pub(crate) fn is_transport_closed(&self) -> bool {
        self.inner.transport_closed.load(Ordering::SeqCst)
    }

    /// Readiness was withdrawn and could not be marked: shut down, and remember why.
    pub(crate) fn give_up(&self) {
        self.inner.given_up.store(true, Ordering::SeqCst);
        self.trigger();
    }

    pub(crate) fn has_given_up(&self) -> bool {
        self.inner.given_up.load(Ordering::SeqCst)
    }

    /// Poll whether it has been triggered.
    pub(crate) fn is_triggered(&self) -> bool {
        self.inner.flag.load(Ordering::SeqCst)
    }

    /// Wait asynchronously until it is triggered (for tokio components).
    pub(crate) async fn wait(&self) {
        loop {
            if self.is_triggered() {
                return;
            }
            // Re-check after creating notified() so a concurrent trigger cannot be missed.
            let notified = self.inner.notify.notified();
            if self.is_triggered() {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)] // tests may fail by panicking
mod tests {
    use super::*;
    use std::time::Duration;

    /// Whoever sees the flag raised can look up what raised it.
    #[test]
    fn the_hosted_event_is_published_before_the_flag_is_raised() {
        struct Seen(Shutdown, Arc<OnceLock<bool>>);
        impl StopHook for Seen {
            fn mark_stop(&self) {
                let _ = self.1.set(self.0.is_triggered());
            }
        }
        let shutdown = Shutdown::hosted();
        let raised_first = Arc::new(OnceLock::new());
        shutdown.attach_step_gate(Arc::new(Seen(shutdown.clone(), Arc::clone(&raised_first))));

        shutdown.trigger();

        assert_eq!(raised_first.get(), Some(&false), "the flag came first");
        assert!(shutdown.is_triggered());
    }

    #[test]
    fn starts_untriggered_then_triggers() {
        let s = Shutdown::new();
        assert!(!s.is_triggered());
        let clone = s.clone();
        clone.trigger();
        assert!(s.is_triggered());
    }

    #[tokio::test]
    async fn wait_returns_after_trigger() {
        // Given a registered waiter, with no timing dependency on the spawned trigger.
        let s = Shutdown::new();
        let waiting = s.wait();
        tokio::pin!(waiting);
        assert!(matches!(
            std::future::poll_fn(|cx| { std::task::Poll::Ready(waiting.as_mut().poll(cx)) }).await,
            std::task::Poll::Pending
        ));
        // When shutdown is triggered, the existing waiter is released.
        s.trigger();
        // Then the wait completes within its bounded failure deadline.
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("wait should return promptly after trigger");
    }
}
