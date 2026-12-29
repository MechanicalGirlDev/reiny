//! Deterministic managed-runtime regressions using the real ordered local engine.

#![expect(
    clippy::expect_used,
    reason = "test fixtures fail loudly on setup errors"
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use prost::Message;
use tokio::time::timeout;

use crate::bindings::{
    EndpointAddress, EndpointContract, InputBinding, MODULE_BINDINGS_VERSION, ModuleBindings,
    ModuleReport, OutputBinding,
};
use crate::engine::{Engine, Key, Local, Presence, QueryParams};
use crate::{Descriptor, MessageType, ModuleContext, Qos, RuntimeOptions};

mod before_run;
mod bridge;
mod decision;
mod delegation;
mod dynamic;
mod encoded_rpc;
mod hosted_admission;
mod lifecycle;
mod policy;
mod ports;
mod rpc;
mod shared;
mod startup;
mod stop;
mod transport;
mod withdrawal;

const PATIENCE: Duration = Duration::from_secs(5);
const DOMAIN: &str = "managed";
const SENDER: &str = "deployment/forwarded/device";
const RECEIVER: &str = "deployment/consumer";

#[derive(Clone, PartialEq, Message)]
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

#[derive(Clone, PartialEq, Message)]
struct OtherProbe {
    #[prost(uint32, tag = "1")]
    value: u32,
}

impl MessageType for OtherProbe {
    const TYPE_NAME: &'static str = "test.OtherProbe";
    const SCHEMA_FINGERPRINT: u64 = 0x5678;
    const DESCRIPTOR: Option<Descriptor> = Some(Descriptor {
        message: "test.OtherProbe",
        file_set: b"managed-test-descriptor",
    });
}

fn bindings(namespace: &str) -> ModuleBindings {
    ModuleBindings {
        version: MODULE_BINDINGS_VERSION,
        namespace: namespace.to_string(),
        endpoint_namespace: namespace.to_string(),
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        children: BTreeMap::new(),
        executables: Vec::new(),
    }
}

fn input(source: &str) -> InputBinding {
    InputBinding {
        contract: contract("test.Probe"),
        sources: vec![endpoint(source, "outgoing")],
    }
}

fn endpoint(namespace: &str, port: &str) -> EndpointAddress {
    EndpointAddress {
        namespace: namespace.to_owned(),
        port: port.to_owned(),
    }
}

fn contract(name: &str) -> EndpointContract {
    EndpointContract {
        type_name: name.to_string(),
        ..EndpointContract::default()
    }
}

fn options(bus: Arc<dyn Engine>, bindings: ModuleBindings) -> RuntimeOptions {
    let mut options = RuntimeOptions::new(&bindings.namespace, bus);
    options.domain = DOMAIN.to_string();
    options.module_bindings = Some(bindings);
    options.module_report_path = None;
    options
}

async fn consumer(bus: Arc<dyn Engine>) -> ModuleContext {
    let mut contract = bindings(RECEIVER);
    contract
        .inputs
        .insert("incoming".to_string(), input(SENDER));
    ModuleContext::open(options(bus, contract))
        .await
        .expect("consumer")
}

async fn producer(bus: Arc<dyn Engine>, namespace: &str) -> ModuleContext {
    let mut contract = bindings(namespace);
    contract.outputs.insert(
        "outgoing".to_string(),
        OutputBinding {
            contract: self::contract("test.Probe"),
        },
    );
    ModuleContext::open(options(bus, contract))
        .await
        .expect("producer")
}

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "reiny-managed-{}-{}-{}",
            std::process::id(),
            crate::engine::now_unix_ns().expect("clock"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).expect("isolated directory");
        Self(path)
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).expect("remove isolated fixture");
    }
}
