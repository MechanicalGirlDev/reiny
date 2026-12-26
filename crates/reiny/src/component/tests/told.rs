//! A stop that arrives while `run` is being polled: the worker has looked for an order and
//! an event, and `run` sees the flag before it looks again. Each `run` here holds its one poll
//! until the flag is raised, so the order of the steps does not depend on timing.

use std::time::Instant;

use super::*;
use crate::bindings::{EndpointContract, OutputBinding};
use crate::encoded::EncodedType;
use crate::engine::STOP_CHUNK;
use crate::engine::{Key, QueryParams};
use crate::{DeclaredPublisher, MessageType};

#[derive(Clone, Copy, Debug)]
enum Then {
    Return,
    Fail,
    Panic,
    /// Release a port and return, without waiting for anything.
    ReleaseAndReturn,
}

struct Factory(Then, mpsc::Sender<()>);

struct Held {
    then: Then,
    polled: mpsc::Sender<()>,
    output: Option<DeclaredPublisher>,
}

impl ComponentFactory for Factory {
    fn create(&self, _: Option<&toml::Table>) -> crate::Result<Box<dyn Component>> {
        Ok(Box::new(Held {
            then: self.0,
            polled: self.1.clone(),
            output: None,
        }))
    }
}

impl Component for Held {
    fn prepare<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            self.output = Some(context.raw_output("out", &EncodedType::of::<graph::Probe>()?)?);
            Ok(())
        })
    }

    fn run<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            if matches!(self.then, Then::ReleaseAndReturn) {
                self.output.take();
                return Ok(());
            }
            self.polled.try_send(())?;
            let end = Instant::now() + PATIENCE;
            while !context.is_shutdown() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(1));
            }
            match self.then {
                Then::Return | Then::ReleaseAndReturn => Ok(()),
                Then::Fail => anyhow::bail!("run failure"),
                Then::Panic => std::panic::resume_unwind(Box::new("run panic")),
            }
        })
    }

    fn stop<'a>(&'a mut self, _: &'a ComponentContext, _: StopReason) -> ComponentFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

fn launch(then: Then, engine: &Arc<Local>) -> (HostHandle, mpsc::Receiver<()>) {
    let (polled, seen) = mpsc::channel(1);
    let mut registry = ComponentRegistry::new();
    registry
        .register("held".into(), Arc::new(Factory(then, polled)))
        .expect("register");
    let mut spec = instance("app/held", "held");
    spec.config_origin = Some(std::env::current_dir().expect("directory"));
    spec.bindings.outputs.insert(
        "out".into(),
        OutputBinding {
            contract: EndpointContract {
                type_name: graph::Probe::TYPE_NAME.into(),
                ..EndpointContract::default()
            },
        },
    );
    let host = ComponentHost::launch(Arc::new(registry), options(engine.clone()), vec![spec])
        .expect("launch");
    (host, seen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_saw_the_stop_order_within_one_poll_stopped_as_told() {
    let (host, mut polled) = launch(Then::Return, &Arc::new(Local::new()));
    timeout(PATIENCE, polled.recv()).await.expect("run");

    let outcome = timeout(PATIENCE, host.stop()).await.expect("stop");

    assert!(matches!(outcome, HostOutcome::Stopped), "{outcome:?}");
}

/// The bus `@stop` raises the flag without any order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_saw_a_stop_request_within_one_poll_stopped_as_asked() {
    let engine = Arc::new(Local::new());
    let (host, mut polled) = launch(Then::Return, &engine);
    timeout(PATIENCE, polled.recv()).await.expect("run");

    let mut replies = engine
        .query(
            &Key::module("components", Some("app/held"), STOP_CHUNK),
            QueryParams {
                payload: None,
                attachment: None,
                timeout: PATIENCE,
            },
        )
        .expect("stop query");
    timeout(PATIENCE, replies.next())
        .await
        .expect("stop reply deadline");

    let outcome = terminal(&host).await;
    assert!(matches!(outcome, HostOutcome::Stopped), "{outcome:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_fails_or_panics_during_a_stop_keeps_its_error() {
    for (then, code) in [
        (Then::Fail, HostErrorCode::Run),
        (Then::Panic, HostErrorCode::Panic),
    ] {
        let (host, mut polled) = launch(then, &Arc::new(Local::new()));
        timeout(PATIENCE, polled.recv()).await.expect("run");

        let outcome = timeout(PATIENCE, host.stop()).await.expect("stop");

        let (primary, _) = failure(outcome);
        assert_eq!(primary.code, code, "{then:?}");
    }
}

/// The port released by returning raises the flag too, and that is not an order.
#[tokio::test]
async fn a_run_that_releases_its_port_and_returns_has_exited_unasked() {
    let (host, _polled) = launch(Then::ReleaseAndReturn, &Arc::new(Local::new()));

    let outcome = terminal(&host).await;
    // An order that comes afterwards changes nothing about what happened.
    let after = timeout(PATIENCE, host.stop()).await.expect("stop");

    assert_eq!(format!("{outcome:?}"), format!("{after:?}"));
    let (primary, _) = failure(outcome);
    assert_eq!(primary.code, HostErrorCode::UnexpectedExit);
}
