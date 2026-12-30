//! The configuration an owned child receives joins the host's fabric without rebinding its socket.

#![allow(clippy::expect_used)]

mod reservation;

use std::collections::BTreeMap;
use std::time::Duration;

use reiny::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    OutputBinding, PortDelegation,
};
use reiny::engine::{EngineSource, Key, Presence, READY_CHUNK};
use reiny::{Descriptor, MessageType, ModuleContext, RuntimeOptions};
use reiny_engine_zenoh::{ZenohOptions, ZenohSource, zenoh};
use tokio::time::timeout;

const PATIENCE: Duration = Duration::from_secs(5);
const DOMAIN: &str = "managed";
const SENDER: &str = "deployment/forwarded/device";

#[derive(Clone, PartialEq, prost::Message)]
struct Probe {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for Probe {
    const TYPE_NAME: &'static str = "test.Probe";
    const SCHEMA_FINGERPRINT: u64 = 0x1234;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "test.Probe",
        file_set: b"managed-test-descriptor",
    });
}

fn contract() -> EndpointContract {
    EndpointContract {
        type_name: Probe::TYPE_NAME.into(),
        ..Default::default()
    }
}

fn host_bindings() -> ModuleBindings {
    ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: SENDER.into(),
        endpoint_namespace: SENDER.into(),
        inputs: BTreeMap::from([(
            "incoming".into(),
            InputBinding {
                contract: contract(),
                sources: vec![EndpointAddress {
                    namespace: "deployment/source".into(),
                    port: "outgoing".into(),
                }],
            },
        )]),
        outputs: BTreeMap::from([(
            "outgoing".into(),
            OutputBinding {
                contract: contract(),
            },
        )]),
        children: BTreeMap::from([(
            "driver".into(),
            PortDelegation {
                inputs: vec!["incoming".into()],
                outputs: vec!["outgoing".into()],
            },
        )]),
        executables: vec!["helper".into()],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_zenoh_configuration_connects_to_host_without_rebinding_its_listener() {
    let mut config = zenoh::Config::default();
    // Children are told the configured address (port 0 is left out), so it has to be a known one.
    let (_reserved, endpoint) = reservation::reserve();
    config
        .insert_json5("listen/endpoints", &format!(r#"["{endpoint}"]"#))
        .expect("listener");
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .expect("no multicast");
    let binding = host_bindings();
    let options = ZenohOptions {
        source: Some(ZenohSource::Config(Box::new(config))),
        ..ZenohOptions::default()
    };
    let child_config = options
        .child_config()
        .expect("child config")
        .expect("zenoh children get a config");
    assert_eq!(child_config.flag, "--engine-config");
    assert_eq!(child_config.file_name, "zenoh.json");
    let child_config = &child_config.contents;
    let bus = options.open().await.expect("host engine");
    let mut opts = RuntimeOptions::new(SENDER, bus.clone());
    opts.domain = DOMAIN.into();
    opts.module_report_path = None;
    opts.module_bindings = Some(binding.clone());
    let _host = ModuleContext::open(opts).await.expect("listening host");
    let parsed: serde_json::Value = serde_json::from_str(child_config).expect("config JSON");
    assert_eq!(parsed["listen"]["endpoints"], serde_json::json!([]));
    assert_eq!(
        parsed["connect"]["endpoints"],
        serde_json::json!([endpoint])
    );
    let mut child_binding = binding.clone();
    child_binding.namespace = format!("{SENDER}/owned/driver");
    child_binding.children.clear();
    let key = Key::module(DOMAIN, Some(&child_binding.namespace), READY_CHUNK);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _watch = bus
        .watch_alive(
            &key,
            Box::new(move |event| {
                // The receiver is gone only during teardown.
                drop(tx.send(event));
            }),
        )
        .expect("watch before child");
    let options = ZenohOptions {
        source: Some(ZenohSource::Config(Box::new(
            zenoh::Config::from_json5(child_config).expect("child config"),
        ))),
        ..ZenohOptions::default()
    };
    let mut opts = RuntimeOptions::new(&child_binding.namespace, options);
    opts.domain = DOMAIN.into();
    opts.module_report_path = None;
    opts.module_bindings = Some(child_binding);
    let child = ModuleContext::open(opts)
        .await
        .expect("child opens without listener collision");
    let _input = child.input::<Probe>("incoming").expect("child input");
    let _output = child.output::<Probe>("outgoing").expect("child output");
    child.ready().expect("child ready");
    assert_eq!(
        timeout(PATIENCE, rx.recv())
            .await
            .expect("same fabric readiness"),
        Some(Presence::Joined(key))
    );
}
