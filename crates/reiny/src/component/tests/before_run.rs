//! Nothing a hosted component sends, calls or replies leaves it before `run`.

use super::*;
use crate::bindings::{EndpointAddress, EndpointContract, InputBinding, OutputBinding, PortKind};
use crate::encoded::EncodedType;
use crate::engine::Key;
use crate::{DeclaredPublisher, DeclaredRpcClient, MessageType};

/// What the component saw of each attempt: its name and the error, if it was refused.
type Seen = mpsc::UnboundedSender<(&'static str, Option<String>)>;

struct Eager(Seen);

struct EagerComponent {
    seen: Seen,
    running: Option<std::sync::mpsc::Sender<()>>,
    /// The component keeps its ports: an admitted one that loses a port is stopped.
    ports: Vec<Box<dyn std::any::Any + Send>>,
}

impl ComponentFactory for Eager {
    fn create(&self, _: Option<&toml::Table>) -> crate::Result<Box<dyn Component>> {
        Ok(Box::new(EagerComponent {
            seen: self.0.clone(),
            running: None,
            ports: Vec::new(),
        }))
    }
}

fn outcome<T, E: std::fmt::Display>(result: Result<T, E>) -> Option<String> {
    result.err().map(|error| error.to_string())
}

async fn attempt(
    seen: &Seen,
    out: &DeclaredPublisher,
    ask: &DeclaredRpcClient,
    when: [&'static str; 2],
) {
    let _ = seen.send((when[0], outcome(out.send(vec![1]))));
    let _ = seen.send((when[1], outcome(ask.call(Vec::new()).await)));
}

impl Component for EagerComponent {
    fn prepare<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            let probe = EncodedType::of::<graph::Probe>()?;
            let out = context.raw_output("out", &probe)?;
            let ask = context.raw_rpc_client("ask", &probe, &probe)?;
            let mut serve = context.raw_rpc_server("serve", &probe, &probe)?;
            let out = Arc::new(out);
            attempt(
                &self.seen,
                &out,
                &ask,
                ["send in prepare", "call in prepare"],
            )
            .await;
            // The test asks now, while the component still prepares.
            let request = serve
                .recv()
                .await
                .ok_or_else(|| anyhow::anyhow!("no request"))?;
            let _ = self
                .seen
                .send(("reply in prepare", outcome(request.reply(Vec::new()).await)));
            let (running, run) = std::sync::mpsc::channel();
            self.running = Some(running);
            let seen = self.seen.clone();
            self.ports = vec![Box::new(out.clone()), Box::new(ask), Box::new(serve)];
            let (tried, before) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = seen.send(("thread before run", outcome(out.send(vec![2]))));
                let _ = tried.send(());
                if run.recv().is_ok() {
                    let _ = seen.send(("thread after run", outcome(out.send(vec![3]))));
                }
            });
            before.recv()?;
            Ok(())
        })
    }

    fn run<'a>(&'a mut self, _: &'a ComponentContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            if let Some(running) = &self.running {
                running.send(())?;
            }
            Box::pin(std::future::pending()).await
        })
    }

    fn stop<'a>(&'a mut self, _: &'a ComponentContext, _: StopReason) -> ComponentFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_leaves_a_component_before_run_and_nothing_is_queued() -> crate::Result<()> {
    let probe = EncodedType::of::<graph::Probe>()?;
    let bus = Arc::new(Local::new());
    let (seen, mut results) = mpsc::unbounded_channel();
    let mut registry = ComponentRegistry::new();
    registry.register("eager".into(), Arc::new(Eager(seen)))?;
    let mut spec = instance("eager", "eager");
    let stream = EndpointContract {
        type_name: graph::Probe::TYPE_NAME.into(),
        ..EndpointContract::default()
    };
    let rpc = EndpointContract {
        kind: PortKind::Rpc,
        response: Some(graph::Probe::TYPE_NAME.into()),
        ..stream.clone()
    };
    spec.bindings
        .outputs
        .insert("out".into(), OutputBinding { contract: stream });
    spec.bindings.outputs.insert(
        "serve".into(),
        OutputBinding {
            contract: rpc.clone(),
        },
    );
    spec.bindings.inputs.insert(
        "ask".into(),
        InputBinding {
            contract: rpc,
            sources: vec![EndpointAddress {
                namespace: "eager".into(),
                port: "serve".into(),
            }],
        },
    );
    // Everything the component publishes, as a consumer of it would see it.
    let (heard, samples) = flume::unbounded();
    let _subscription = bus.subscribe(
        &Key::output("components", "eager", "out", probe.type_name()),
        Box::new(move |sample| {
            let _ = heard.send(sample.payload.clone());
        }),
    )?;
    let host = ComponentHost::launch(Arc::new(registry), options(bus.clone()), vec![spec])?;
    let server = Key::output("components", "eager", "serve", probe.type_name());
    let asking = bus.clone();
    let asked = tokio::spawn(async move {
        let mut said = Vec::new();
        loop {
            match said.len() {
                2 => break,
                _ => said.push(timeout(PATIENCE, results.recv()).await?),
            }
        }
        let context = crate::engine::QueryParams {
            payload: Some(Vec::new()),
            attachment: crate::bus_metadata::fingerprint(Some(graph::Probe::SCHEMA_FINGERPRINT)),
            timeout: PATIENCE,
        };
        let _replies = asking.query(&server, context)?;
        while said.len() < 5 {
            said.push(timeout(PATIENCE, results.recv()).await?);
        }
        anyhow::Ok(said)
    });
    let said = asked.await??;
    for (what, error) in said.into_iter().flatten() {
        if what == "thread after run" {
            assert_eq!(error, None, "{what}");
        } else {
            let error = error.unwrap_or_else(|| "sent".into());
            assert!(
                error.contains("component 'eager' cannot") && error.contains("before run()"),
                "{what}: {error}"
            );
        }
    }
    assert_eq!(timeout(PATIENCE, samples.recv_async()).await??, vec![3]);
    assert!(samples.is_empty(), "something was queued");
    assert!(matches!(host.stop().await, HostOutcome::Stopped));
    Ok(())
}
