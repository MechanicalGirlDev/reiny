//! The native reiny module of the service tests (`tests/apply/services.rs`): it speaks to ROS
//! services with ordinary protobuf messages.
//!
//! usage: `native-services` MODE DIRECTORY NAME FINGERPRINTS, and the arguments of the launcher. It
//! does and writes the same as `tests/nodes/services.py`. The fingerprints are those `protoc` gives
//! for the four messages of the two services.
#![allow(clippy::print_stderr)] // a test program

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use reiny::encoded::EncodedType;
use reiny::{DeclaredRequest, DeclaredRpcClient, ModuleContext, RuntimeOptions, run_with};
use reiny_engine_zenoh::ZenohOptions;

const BURST: i64 = 6;
const TYPES: [&str; 4] = [
    "std_srvs.srv.SetBool_Request",
    "std_srvs.srv.SetBool_Response",
    "rcl_interfaces.srv.SetParameters_Request",
    "rcl_interfaces.srv.SetParameters_Response",
];

#[derive(Clone, PartialEq, Message)]
struct Enable {
    #[prost(bool, tag = "1")]
    data: bool,
}

#[derive(Clone, PartialEq, Message)]
struct Enabled {
    #[prost(bool, tag = "1")]
    success: bool,
    #[prost(string, tag = "2")]
    message: String,
}

#[derive(Clone, PartialEq, Message)]
struct Value {
    #[prost(uint32, tag = "1")]
    ty: u32,
    #[prost(sint64, tag = "3")]
    integer: i64,
    #[prost(bytes = "vec", tag = "6")]
    bytes: Vec<u8>,
    #[prost(double, repeated, tag = "9")]
    doubles: Vec<f64>,
    #[prost(string, repeated, tag = "10")]
    strings: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
struct Parameter {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(message, optional, tag = "2")]
    value: Option<Value>,
}

#[derive(Clone, PartialEq, Message)]
struct Set {
    #[prost(message, repeated, tag = "1")]
    parameters: Vec<Parameter>,
}

#[derive(Clone, PartialEq, Message)]
struct Outcome {
    #[prost(bool, tag = "1")]
    successful: bool,
    #[prost(string, tag = "2")]
    reason: String,
}

#[derive(Clone, PartialEq, Message)]
struct Outcomes {
    #[prost(message, repeated, tag = "1")]
    results: Vec<Outcome>,
}

#[allow(clippy::cast_precision_loss)] // small numbers
fn question(who: &str, n: i64) -> Set {
    let value = Value {
        ty: 9,
        integer: -n,
        bytes: vec![n.to_le_bytes()[0]],
        doubles: vec![n as f64, 0.5],
        strings: vec![who.into(), n.to_string()],
    };
    let parameter = |name: String, value| Parameter { name, value };
    Set {
        parameters: vec![
            parameter(who.into(), Some(value)),
            parameter(n.to_string(), None),
        ],
    }
}

fn results(asked: &Set) -> Outcomes {
    let outcome = |parameter: &Parameter| {
        let value = parameter.value.clone().unwrap_or_default();
        let bytes: f64 = value.bytes.iter().map(|byte| f64::from(*byte)).sum();
        // The sum of nothing is -0.0, which would be written so.
        let total = value.doubles.iter().sum::<f64>() * 2.0 + bytes + 0.0;
        let strings = value.strings.join("/");
        Outcome {
            successful: value.integer < 0,
            reason: format!("{} {strings} {total:.0}", parameter.name),
        }
    };
    Outcomes {
        results: asked.parameters.iter().map(outcome).collect(),
    }
}

#[derive(Clone)]
struct Notes(String);

impl Notes {
    fn write(&self, what: &str, line: &str) -> std::io::Result<()> {
        let path = format!("{}.{what}", self.0);
        let mut file = std::fs::File::options()
            .append(true)
            .create(true)
            .open(path)?;
        file.write_all(format!("{line}\n").as_bytes())
    }

    /// Read what was asked for and write that down.
    fn served(&self, request: &DeclaredRequest) -> reiny::Result<Set> {
        let asked = Set::decode(request.payload())?;
        self.write("served", &names(&asked))?;
        Ok(asked)
    }
}

fn names(asked: &Set) -> String {
    let names: Vec<_> = asked.parameters.iter().map(|one| &*one.name).collect();
    names.join(" ")
}

async fn serve(
    cloudy: ModuleContext,
    mode: String,
    name: String,
    notes: Notes,
    types: [EncodedType; 4],
) -> reiny::Result<()> {
    let [enable, enabled, set, outcomes] = &types;
    let mut enabling = cloudy.raw_rpc_server("enable", enable, enabled)?;
    let mut setting = cloudy.raw_rpc_server("set", set, outcomes)?;
    cloudy.ready()?;
    let mut open = Vec::new();
    let mut started = false;
    loop {
        tokio::select! {
            () = cloudy.shutdown() => break,
            Some(request) = enabling.recv() => {
                let success = Enable::decode(request.payload())?.data;
                let message = format!("{name} {}", u8::from(success));
                request.reply(Enabled { success, message }.encode_to_vec()).await?;
            }
            Some(request) = setting.recv() => {
                if mode == "sink" {
                    continue;
                }
                let asked = notes.served(&request)?;
                if mode == "serve" {
                    request.reply(results(&asked).encode_to_vec()).await?;
                } else {
                    open.push((request, asked));
                }
            }
            () = tokio::time::sleep(Duration::from_millis(20)), if mode == "defer" => {
                started |= i64::try_from(open.len())? == 3 * BURST;
                if started && !open.is_empty() {
                    let (request, asked) = open.remove(open.len() / 2);
                    notes.write("answered", &names(&asked))?;
                    request.reply(results(&asked).encode_to_vec()).await?;
                }
            }
        }
    }
    notes.write("clean", "")?;
    Ok(())
}

async fn call(client: Arc<DeclaredRpcClient>, who: String, n: i64, notes: Notes) {
    let asked = question(&who, n);
    let line = match client.call(asked.encode_to_vec()).await {
        Ok(answer) if Outcomes::decode(&*answer).is_ok_and(|got| got == results(&asked)) => {
            format!("set {n}")
        }
        Ok(_) => format!("BAD set {n}"),
        // ROS clients do not get to know of it either.
        Err(error) => {
            let _ = notes.write("failed", &format!("{n}: {error}"));
            return;
        }
    };
    let _ = notes.write("heard", &line);
}

async fn enable(client: Arc<DeclaredRpcClient>, n: i64, notes: Notes) -> reiny::Result<()> {
    let data = n % 2 == 1;
    let Ok(answer) = client.call(Enable { data }.encode_to_vec()).await else {
        return Ok(());
    };
    let answer = Enabled::decode(&*answer)?;
    let (server, said) = answer.message.split_once(' ').unwrap_or_default();
    let right = answer.success == data && said == u8::from(data).to_string();
    let bad = if right { "" } else { "BAD " };
    notes.write("heard", &format!("{bad}enable {n} {server}"))?;
    Ok(())
}

async fn ask(
    cloudy: ModuleContext,
    mode: String,
    name: String,
    notes: Notes,
    types: [EncodedType; 4],
) -> reiny::Result<()> {
    let who = format!("{name}-{}", std::process::id());
    let [request, response, set, outcomes] = &types;
    let enabling = Arc::new(cloudy.raw_rpc_client("enable", request, response)?);
    let setting = Arc::new(cloudy.raw_rpc_client("set", set, outcomes)?);
    cloudy.ready()?;
    // There is no presence for encoded services: ask until somebody answers.
    while enabling
        .call(Enable::default().encode_to_vec())
        .await
        .is_err()
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let calls = match mode.as_str() {
        "waiting" => {
            let open = setting
                .call_with_timeout(question(&who, 1).encode_to_vec(), Duration::from_mins(10));
            notes.write("waiting", "")?;
            tokio::select! {
                () = cloudy.shutdown() => notes.write("clean", "")?,
                _ = open => notes.write("heard", "BAD an answer")?,
            }
            return Ok(());
        }
        "burst" | "garbage" => BURST,
        _ => i64::MAX,
    };
    if mode == "garbage" {
        // No protobuf message, under the right type.
        if let Err(error) = setting.call(vec![0xff]).await {
            notes.write("failed", &error.to_string())?;
        }
    }
    let mut n = 0;
    while mode == "flood" && !cloudy.is_shutdown() {
        let mut large = question(&who, 1);
        large.parameters[1].name = "x".repeat(1 << 20);
        let setting = Arc::clone(&setting);
        tokio::spawn(async move { setting.call(large.encode_to_vec()).await });
        n += 1;
        if n == 50 {
            notes.write("flooding", "")?;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    while n < calls && !cloudy.is_shutdown() {
        n += 1;
        tokio::spawn(call(Arc::clone(&setting), who.clone(), n, notes.clone()));
        if mode == "ask" {
            tokio::spawn(enable(Arc::clone(&enabling), n, notes.clone()));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    cloudy.shutdown().await;
    notes.write("clean", "")?;
    Ok(())
}

fn main() -> reiny::Result<()> {
    let arguments: Vec<String> = std::env::args().collect();
    let [_, mode, directory, name, schemas, ..] = arguments.as_slice() else {
        eprintln!("usage: native-services MODE DIRECTORY NAME FINGERPRINTS");
        return Ok(());
    };
    let notes = Notes(format!("{directory}/{name}"));
    notes.write("pid", &std::process::id().to_string())?;
    let mut types = Vec::new();
    for (ty, schema) in TYPES.iter().zip(schemas.split(',')) {
        types.push(EncodedType::new(
            *ty,
            reiny_core::SCHEMA_FINGERPRINT_VERSION,
            schema.parse()?,
        )?);
    }
    let types = <[EncodedType; 4]>::try_from(types);
    let types = types.map_err(|_| anyhow::anyhow!("four fingerprints are needed"))?;
    let options = RuntimeOptions::from_args(name, ZenohOptions::default());
    let (mode, name) = (mode.clone(), name.clone());
    match mode.as_str() {
        "serve" | "defer" | "mute" | "sink" => {
            run_with(options, |cloudy| serve(cloudy, mode, name, notes, types))
        }
        _ => run_with(options, |cloudy| ask(cloudy, mode, name, notes, types)),
    }
}
