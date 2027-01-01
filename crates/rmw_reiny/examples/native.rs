//! The native reiny module of the container tests (`tests/apply`): it speaks to ROS nodes with
//! ordinary protobuf messages, whose field *k* + 1 is field *k* of the `.msg`.
//!
//! usage: native MODE DIRECTORY NAME FINGERPRINTS, and the arguments of the launcher. It does and
//! writes the same as `tests/nodes/node.py`. The fingerprints are those `protoc` gives for
//! `tests/proto`.
#![allow(clippy::print_stderr)] // a test program

use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use prost::Message;
use reiny::{ModuleContext, RawEnvelope, RuntimeOptions, run_with};
use reiny_engine_zenoh::ZenohOptions;
use zenoh::Wait;

const BYTES: u32 = 256 * 8192;

#[derive(Clone, PartialEq, Message)]
struct Text {
    #[prost(string, tag = "1")]
    data: String,
}

#[derive(Clone, PartialEq, Message)]
struct Time {
    #[prost(sint32, tag = "1")]
    sec: i32,
    #[prost(uint32, tag = "2")]
    nanosec: u32,
}

#[derive(Clone, PartialEq, Message)]
struct Header {
    #[prost(message, optional, tag = "1")]
    stamp: Option<Time>,
    #[prost(string, tag = "2")]
    frame_id: String,
}

#[derive(Clone, PartialEq, Message)]
struct Point {
    #[prost(double, repeated, tag = "1")]
    positions: Vec<f64>,
    #[prost(double, repeated, tag = "2")]
    velocities: Vec<f64>,
    #[prost(double, repeated, tag = "3")]
    accelerations: Vec<f64>,
    #[prost(double, repeated, tag = "4")]
    effort: Vec<f64>,
    /// `builtin_interfaces/Duration` has the fields of `Time`.
    #[prost(message, optional, tag = "5")]
    time_from_start: Option<Time>,
}

#[derive(Clone, PartialEq, Message)]
struct Path {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(string, repeated, tag = "2")]
    joint_names: Vec<String>,
    #[prost(message, repeated, tag = "3")]
    points: Vec<Point>,
}

#[derive(Clone, PartialEq, Message)]
struct Image {
    #[prost(message, optional, tag = "1")]
    header: Option<Header>,
    #[prost(uint32, tag = "2")]
    height: u32,
    #[prost(uint32, tag = "3")]
    width: u32,
    #[prost(string, tag = "4")]
    encoding: String,
    #[prost(uint32, tag = "5")]
    is_bigendian: u32,
    #[prost(uint32, tag = "6")]
    step: u32,
    #[prost(bytes = "vec", tag = "7")]
    data: Vec<u8>,
}

fn header(sec: i32, nanosec: u32, who: &str) -> Header {
    Header {
        stamp: Some(Time { sec, nanosec }),
        frame_id: who.into(),
    }
}

fn text(who: &str, n: i32) -> Text {
    Text {
        data: format!("{who} {n}"),
    }
}

fn path(who: &str, n: i32) -> Path {
    let point = |shift| Point {
        positions: vec![f64::from(n), f64::from(n) + 0.5],
        accelerations: vec![-f64::from(n)],
        time_from_start: Some(Time {
            sec: -n - shift,
            nanosec: n.unsigned_abs(),
        }),
        ..Point::default()
    };
    Path {
        header: Some(header(n, 7, who)),
        joint_names: vec![who.into(), "j1".into()],
        points: vec![point(0), point(1)],
    }
}

fn image(who: &str, n: i32) -> Image {
    let byte = |index: u32| (index * 7 + n.unsigned_abs()).to_le_bytes()[0];
    Image {
        header: Some(header(0, 0, who)),
        height: 1,
        width: n.unsigned_abs(),
        encoding: "mono8".into(),
        is_bigendian: 1,
        step: BYTES,
        data: (0..BYTES).map(byte).collect(),
    }
}

/// The line for a received message: what it is, and whether it is right.
fn heard(topic: &str, payload: &[u8]) -> reiny::Result<String> {
    let (who, n, right) = match topic {
        "text" => {
            let message = Text::decode(payload)?;
            let (who, n) = message.data.split_once(' ').unwrap_or_default();
            let n = n.parse().unwrap_or_default();
            (who.to_owned(), n, message == text(who, n))
        }
        "path" => {
            let message = Path::decode(payload)?;
            let header = message.header.clone().unwrap_or_default();
            let n = header.stamp.unwrap_or_default().sec;
            let right = message == path(&header.frame_id, n);
            (header.frame_id, n, right)
        }
        _ => {
            let message = Image::decode(payload)?;
            let who = message.header.clone().unwrap_or_default().frame_id;
            let n = i32::try_from(message.width)?;
            let right = message == image(&who, n);
            (who, n, right)
        }
    };
    let bad = if right { "" } else { "BAD " };
    Ok(format!("{bad}{topic} {who} {n}"))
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
}

const TYPES: [(&str, &str); 3] = [
    ("text", "std_msgs.msg.String"),
    ("path", "trajectory_msgs.msg.JointTrajectory"),
    ("image", "sensor_msgs.msg.Image"),
];

#[allow(clippy::too_many_lines)] // one mode after the other
async fn module(
    cloudy: ModuleContext,
    mode: String,
    name: String,
    notes: Notes,
    schemas: Vec<u64>,
) -> reiny::Result<()> {
    let ports = || {
        TYPES
            .iter()
            .zip(&schemas)
            .map(|((port, ty), schema)| (*port, *ty, *schema))
    };
    let mut publishers = Vec::new();
    match mode.as_str() {
        "talk" | "unspun" | "gated" => {
            for (port, ty, schema) in ports() {
                publishers.push(cloudy.raw_output(port, ty, schema)?);
            }
        }
        "listen" => {
            for (port, ty, schema) in ports() {
                let mut input = cloudy.raw_input(port, ty, schema)?;
                let notes = notes.clone();
                tokio::spawn(async move {
                    while let Some(RawEnvelope { payload, .. }) = input.recv().await {
                        let line = heard(port, &payload);
                        let line = line.unwrap_or_else(|error| format!("BAD {port} {error}"));
                        let _ = notes.write("heard", &line);
                    }
                    std::future::pending::<()>().await;
                });
            }
        }
        "latch" => {
            let publisher = cloudy.raw_output("map", TYPES[0].1, schemas[0])?;
            let data = format!("{name} map");
            publisher.send(Text { data }.encode_to_vec())?;
            publishers.push(publisher);
        }
        "late" => {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let mut input = cloudy.raw_input("map", TYPES[0].1, schemas[0])?;
            cloudy.ready()?;
            let map = input
                .recv()
                .await
                .map(|sample| Text::decode(&*sample.payload));
            let map = map.transpose()?.unwrap_or_default();
            notes.write("heard", &format!("first {}", map.data))?;
            cloudy.shutdown().await;
            return Ok(());
        }
        // Blocks the only thread of its main function, as a stuck callback does.
        "hang" => {
            let _input = cloudy.raw_input("text", TYPES[0].1, schemas[0])?;
            cloudy.ready()?;
            notes.write("hung", "")?;
            block();
        }
        // Waits with only one of its ports open.
        "stall" | "stall-deaf" | "unspun-deaf" => {
            let _output = cloudy.raw_output("text", TYPES[0].1, schemas[0])?;
            if mode == "unspun-deaf" {
                cloudy.ready()?;
            }
            notes.write("waiting", "")?;
            if mode != "stall" {
                block();
            }
            cloudy.shutdown().await;
            notes.write("clean", "")?;
            return Ok(());
        }
        "brief" => {
            let output = cloudy.raw_output("text", TYPES[0].1, schemas[0])?;
            cloudy.ready()?;
            output.send(text(&name, 1).encode_to_vec())?;
            return Ok(());
        }
        "flood" => {
            for (port, ty, schema) in ports() {
                publishers.push(cloudy.raw_output(port, ty, schema)?);
            }
            cloudy.ready()?;
            let large = image(&name, 1).encode_to_vec();
            let stopped = Arc::new(AtomicBool::new(false));
            let (flooding, stop) = (notes.clone(), Arc::clone(&stopped));
            let flood = std::thread::spawn(move || -> reiny::Result<()> {
                for n in 1.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    publishers[0].send(text(&name, n).encode_to_vec())?;
                    if n % 10 == 0 {
                        publishers[2].send(large.clone())?;
                    }
                    if n == 100 {
                        flooding.write("flooding", "")?;
                    }
                }
                Ok(())
            });
            cloudy.shutdown().await;
            stopped.store(true, Ordering::Relaxed);
            let _ = flood.join();
            notes.write("clean", "")?;
            return Ok(());
        }
        other => anyhow::bail!("unknown mode {other}"),
    }
    cloudy.ready()?;
    let mut n = 0;
    while !cloudy.is_shutdown() {
        tokio::select! {
            () = cloudy.shutdown() => break,
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        if mode == "talk" {
            n += 1;
            publishers[0].send(text(&name, n).encode_to_vec())?;
            publishers[1].send(path(&name, n).encode_to_vec())?;
            if n % 10 == 0 {
                publishers[2].send(image(&name, n).encode_to_vec())?;
            }
        }
    }
    notes.write("clean", "")?;
    Ok(())
}

fn block() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// A zenoh router as a process of its own, which a test can suspend.
fn router(notes: &Notes) -> reiny::Result<()> {
    let mut config = zenoh::Config::default();
    for (key, value) in [
        ("mode", "'router'"),
        ("listen/endpoints", "['tcp/127.0.0.1:0']"),
        ("scouting/multicast/enabled", "false"),
        ("scouting/gossip/enabled", "false"),
    ] {
        let set = config.insert_json5(key, value);
        set.map_err(|error| anyhow::anyhow!("{key}: {error}"))?;
    }
    let session = zenoh::open(config).wait();
    let session = session.map_err(|error| anyhow::anyhow!("{error}"))?;
    let locators = session.info().locators().wait();
    notes.write("endpoint", &locators[0].to_string())?;
    block()
}

fn main() -> reiny::Result<()> {
    let arguments: Vec<String> = std::env::args().collect();
    let [_, mode, directory, name, schemas, ..] = arguments.as_slice() else {
        eprintln!("usage: native MODE DIRECTORY NAME FINGERPRINTS");
        return Ok(());
    };
    let notes = Notes(format!("{directory}/{name}"));
    notes.write("pid", &std::process::id().to_string())?;
    match mode.as_str() {
        "router" => return router(&notes),
        "early" => {
            notes.write("waiting", "")?;
            block();
        }
        "gated" => {
            while !std::path::Path::new(&format!("{directory}/gate.open")).exists() {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        _ => {}
    }
    let schemas = schemas
        .split(',')
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let options = RuntimeOptions::from_args(name, ZenohOptions::default());
    let (mode, name) = (mode.clone(), name.clone());
    run_with(options, |cloudy| module(cloudy, mode, name, notes, schemas))
}
