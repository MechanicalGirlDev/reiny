//! The reiny RPC ports behind the services and clients of the node, which stay open like the ports
//! of topics.
//!
//! A service can move a motor: a request is sent once and handed to the node once, never again by
//! itself. ROS knows no failed call, so what reiny reports as one (no server, a busy one, an
//! error, no answer in time) is logged here, and the ROS client sees no answer. Whatever can wait
//! for the network runs on the thread of the module, not on that of the node.

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use reiny::encoded::EncodedType;
use reiny::engine::{Guard, Key};
use reiny::{CallError, DeclaredRequest, DeclaredRpcClient, DeclaredRpcServer};
use tokio::sync::{Notify, Semaphore, mpsc};
use tokio::task::AbortHandle;

use super::ffi::{Fail, Result, present};
use super::message::{Message, MessageType};
use super::module::Module;
use super::ports::{Gid, describe, gid, now};
use super::sys::{
    messages, rmw_request_id_t, rmw_service_info_t, rosidl_service_type_support_t, writer_guid,
};
use super::waiting::{Queue, lock};

/// How many requests of one client or service may be open: as many as wait in a reiny server.
pub(crate) const OPEN: usize = 256;
/// ROS has no limit for a call, and a client that gives up does not say so here.
const PATIENCE: Duration = Duration::from_hours(1);
/// How long the calls of a client that is gone are still followed, to log those that fail.
const LINGER: Duration = Duration::from_secs(10);

/// The two types of a service.
#[derive(Clone, Copy)]
pub(crate) struct Types {
    pub(crate) request: Message,
    pub(crate) response: Message,
}

impl Types {
    /// # Safety
    /// `support` is null or a service type support of a loaded message library, which stays
    /// loaded as long as the result is used.
    pub(crate) unsafe fn of(support: *const rosidl_service_type_support_t) -> Result<Self> {
        present(support, "type support")?;
        // SAFETY: not null, and a live type support by the caller's word.
        let [request, response] = unsafe { messages(support) }?;
        Ok(Self { request, response })
    }

    fn encoded(self) -> anyhow::Result<[EncodedType; 2]> {
        let of = |ty: &MessageType| {
            let version = reiny_core::SCHEMA_FINGERPRINT_VERSION;
            EncodedType::new(&ty.name, version, ty.fingerprint)
        };
        Ok([of(self.request.ty)?, of(self.response.ty)?])
    }
}

/// The way out of an RPC client of the leaf, with the types that it was opened with.
pub(crate) type TypedClient = ([EncodedType; 2], Way);
pub(crate) type Way = mpsc::Sender<Outgoing>;
/// A request that waits to be sent, and its number.
pub(crate) type Outgoing = (Arc<Calls>, i64, Vec<u8>);

/// The last number given to a request. No two in the process have the same: an answer to a service
/// that has gone must not fit a request to the next one.
static LAST: AtomicI64 = AtomicI64::new(0);

/// Numbered entries, of which only the latest [`OPEN`] are kept.
pub(crate) struct Open<T>(BTreeMap<i64, T>);

impl<T> Open<T> {
    fn none() -> Mutex<Self> {
        Mutex::new(Self(BTreeMap::new()))
    }

    /// Returns the number of the new entry, and the oldest entry if it had to go.
    fn add(&mut self, entry: T) -> (i64, Option<T>) {
        let number = LAST.fetch_add(1, Ordering::Relaxed) + 1;
        self.0.insert(number, entry);
        let full = self.0.len() > OPEN;
        let oldest = full.then(|| self.0.pop_first()).flatten();
        (number, oldest.map(|(_, entry)| entry))
    }
}

/// The requests to one service of the node.
pub(crate) struct Requests {
    /// The next one. The others wait in reiny, which holds 256 and refuses more as busy.
    pub(crate) next: Arc<Queue<(DeclaredRequest, u64)>>,
    room: Semaphore,
    /// Taken by the node and not answered yet.
    taken: Mutex<Open<DeclaredRequest>>,
}

impl Requests {
    /// The next request and when it arrived.
    pub(crate) fn pop(&self) -> Option<(DeclaredRequest, u64)> {
        let next = self.next.pop();
        if next.is_some() {
            self.room.add_permits(1);
        }
        next
    }

    /// Keep a request until its answer. Returns its number.
    pub(crate) fn take(&self, module: &'static Module, request: DeclaredRequest) -> i64 {
        let (number, oldest) = lock(&self.taken).add(request);
        if let Some(oldest) = oldest {
            module.runtime.spawn(async move {
                tracing::warn!("giving up the oldest of {OPEN} requests without an answer");
                drop(oldest);
            });
        }
        number
    }

    /// The request `number`, if it still waits for its answer, and whether there ever was one.
    pub(crate) fn answered(&self, number: i64) -> (Option<DeclaredRequest>, bool) {
        let known = (1..=LAST.load(Ordering::Relaxed)).contains(&number);
        (lock(&self.taken).0.remove(&number), known)
    }
}

/// One RPC server of the leaf, and the service of the node that gets its requests now.
pub(crate) struct ServerPort {
    types: [EncodedType; 2],
    current: Arc<Mutex<Current>>,
    left: Arc<Notify>,
    _schemas: [Guard; 2],
}

struct Current {
    requests: Option<Arc<Requests>>,
    /// A service has gone, and what waits in reiny was for it, not for the next one.
    stale: bool,
}

impl ServerPort {
    /// End the service. What it has not answered gets no answer: its callers are told so.
    pub(crate) fn leave(&self, module: &'static Module) {
        let mut current = lock(&self.current);
        current.stale = true;
        if let Some(requests) = current.requests.take() {
            requests.room.close();
            module.runtime.spawn(async move { drop(requests) });
        }
        self.left.notify_one();
    }
}

/// Hand the requests to the service of the node, one after the other.
async fn serve(mut server: DeclaredRpcServer, current: Arc<Mutex<Current>>, left: Arc<Notify>) {
    loop {
        let request = tokio::select! {
            biased;
            () = left.notified() => None,
            // Never after a stop: to end this task would close the port.
            Some(request) = server.recv() => Some(request),
        };
        let received = now();
        let (requests, stale) = {
            let mut current = lock(&current);
            (current.requests.clone(), std::mem::take(&mut current.stale))
        };
        if let Some(request) = request {
            if let Some(requests) = requests.filter(|_| !stale)
                && let Ok(room) = requests.room.acquire().await
            {
                room.forget();
                requests.next.push((request, received));
            } else {
                refuse(request).await;
            }
        }
        if stale {
            loop {
                tokio::select! {
                    biased;
                    Some(request) = server.recv() => refuse(request).await,
                    () = std::future::ready(()) => break,
                }
            }
        }
    }
}

async fn refuse(request: DeclaredRequest) {
    if let Err(error) = request.reply_err("the service is closed").await {
        tracing::warn!("cannot refuse a request: {error:#}");
    }
}

/// The calls of one client of the node.
pub(crate) struct Calls {
    pub(crate) gid: Gid,
    /// Without an answer yet, and what waits for that once the request is sent.
    open: Mutex<Open<Option<AbortHandle>>>,
    /// Number, payload and time of arrival.
    pub(crate) answers: Arc<Queue<(i64, Vec<u8>, u64)>>,
    failed: AtomicU64,
}

/// Send the requests in the order of the calls. This can wait for the network.
async fn send(port: Arc<DeclaredRpcClient>, mut requests: mpsc::Receiver<Outgoing>) {
    while let Some((calls, number, payload)) = requests.recv().await {
        let port = Arc::clone(&port);
        let mut call = Box::pin(async move { port.call_with_timeout(payload, PATIENCE).await });
        // reiny sends with the first poll. To drop the call later only gives up its answer.
        let first = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
        let mut open = lock(&calls.open);
        match first {
            Poll::Ready(Err(error @ CallError::Engine(_))) => {
                open.0.remove(&number);
                tracing::warn!("a service request was not sent: {error}");
            }
            Poll::Ready(answer) => {
                drop(open);
                calls.end(number, answer);
            }
            Poll::Pending => {
                if let Some(waiting) = open.0.get_mut(&number) {
                    let calls = Arc::clone(&calls);
                    let wait = async move { calls.end(number, call.await) };
                    *waiting = Some(tokio::spawn(wait).abort_handle());
                }
            }
        }
    }
}

impl Calls {
    /// Accept a request, which then is sent once whatever becomes of the client. Returns its
    /// number.
    pub(crate) fn send(self: &Arc<Self>, out: &Way, payload: Vec<u8>) -> Result<i64> {
        // Held over both, so that the numbers are in the order of sending.
        let mut open = lock(&self.open);
        let way = out
            .try_reserve()
            .map_err(|_| Fail::error(format!("{OPEN} requests wait to be sent already")))?;
        let (number, oldest) = open.add(None);
        way.send((Arc::clone(self), number, payload));
        drop(open);
        if let Some(oldest) = oldest {
            oldest.inspect(AbortHandle::abort);
            self.unanswered(&format!("the oldest of {OPEN} open requests is given up"));
        }
        Ok(number)
    }

    fn end(&self, number: i64, answer: std::result::Result<Vec<u8>, CallError>) {
        lock(&self.open).0.remove(&number);
        match answer {
            Ok(payload) => self.answers.push((number, payload, now())),
            Err(error) => self.unanswered(&error),
        }
    }

    /// The 1st, 2nd, 4th, 8th... time: a node may ask again and again.
    fn unanswered(&self, why: &dyn std::fmt::Display) {
        let count = self.failed.fetch_add(1, Ordering::Relaxed) + 1;
        if count.is_power_of_two() {
            tracing::warn!(count, "a service call gets no answer: {why}");
        }
    }

    /// The client is gone. What is not sent yet still goes out, and soon nothing waits any more.
    pub(crate) async fn abandon(self: Arc<Self>) {
        tokio::time::sleep(LINGER).await;
        let open = std::mem::take(&mut lock(&self.open).0);
        open.into_values().flatten().for_each(|call| call.abort());
    }
}

impl Module {
    /// Serve the output `port` of this leaf for one service of the node.
    pub(crate) fn serve(
        &'static self,
        port: &str,
        types: Types,
    ) -> anyhow::Result<(Arc<ServerPort>, Arc<Requests>)> {
        let requests = Arc::new(Requests {
            next: Arc::new(Queue::new(1)),
            room: Semaphore::new(1),
            taken: Open::none(),
        });
        let served = {
            let mut servers = lock(&self.ports.servers);
            if let Some(served) = servers.get(port) {
                check(&served.types, types)?;
                let mut current = lock(&served.current);
                anyhow::ensure!(
                    current.requests.is_none(),
                    "this leaf offers the service already, and each request has one receiver"
                );
                current.requests = Some(Arc::clone(&requests));
                Arc::clone(served)
            } else {
                // With its receiver from the start: a caller may see it at once.
                let served = Arc::new(self.open_server(port, types, Arc::clone(&requests))?);
                servers.insert(port.to_owned(), Arc::clone(&served));
                served
            }
        };
        self.announce_when_complete()?;
        Ok((served, requests))
    }

    fn open_server(
        &'static self,
        port: &str,
        types: Types,
        first: Arc<Requests>,
    ) -> anyhow::Result<ServerPort> {
        let [request, response] = types.encoded()?;
        let server = self.context.raw_rpc_server(port, &request, &response)?;
        let namespace = &self.bindings.endpoint_namespace;
        let key = Key::output(self.context.domain(), namespace, port, request.type_name());
        let current = Arc::new(Mutex::new(Current {
            requests: Some(first),
            stale: false,
        }));
        let left = Arc::new(Notify::new());
        self.runtime
            .spawn(serve(server, Arc::clone(&current), Arc::clone(&left)));
        Ok(ServerPort {
            types: [request, response],
            current,
            left,
            _schemas: [
                describe(self.engine.as_ref(), &key, types.request.ty)?,
                describe(self.engine.as_ref(), &key, types.response.ty)?,
            ],
        })
    }

    /// Open the input `port` of this leaf for one client of the node.
    pub(crate) fn caller(
        &'static self,
        port: &str,
        types: Types,
    ) -> anyhow::Result<(Way, Arc<Calls>)> {
        static CLIENTS: AtomicU64 = AtomicU64::new(0);

        let out = {
            let mut clients = lock(&self.ports.clients);
            if !clients.contains_key(port) {
                let [request, response] = types.encoded()?;
                let client = self.context.raw_rpc_client(port, &request, &response)?;
                let (out, requests) = mpsc::channel(OPEN);
                self.runtime.spawn(send(Arc::new(client), requests));
                clients.insert(port.to_owned(), ([request, response], out));
            }
            let (opened, out) = &clients[port];
            check(opened, types)?;
            out.clone()
        };
        self.announce_when_complete()?;
        let name = format!("{port}/clients/{}", CLIENTS.fetch_add(1, Ordering::Relaxed));
        let calls = Arc::new(Calls {
            gid: gid(&self.bindings.endpoint_namespace, &name),
            open: Open::none(),
            answers: Arc::new(Queue::new(OPEN)),
            failed: AtomicU64::new(0),
        });
        Ok((out, calls))
    }

    /// How many servers the declared `service` has: here, or present at the other side.
    pub(crate) fn count_servers(&self, service: &str) -> usize {
        let Some((port, _)) = self.declared(service, true) else {
            return 0;
        };
        if self.bindings.inputs.contains_key(port) {
            return self.count_present(port);
        }
        let servers = lock(&self.ports.servers);
        let here = servers.get(port);
        usize::from(here.is_some_and(|here| lock(&here.current).requests.is_some()))
    }

    /// How many clients the declared `service` has. Who calls a server is not known: it is one,
    /// as for the readers of a topic.
    #[cfg_attr(
        feature = "humble",
        expect(dead_code, reason = "its ROS cannot ask: see `sys`")
    )]
    pub(crate) fn count_clients(&self, service: &str) -> usize {
        let Some((port, output)) = self.declared(service, true) else {
            return 0;
        };
        if output {
            return 1;
        }
        // The map has one share of it, each client another.
        let clients = lock(&self.ports.clients);
        let client = clients.get(port);
        client.map_or(0, |(_, out)| out.strong_count() - 1)
    }
}

fn check(opened: &[EncodedType; 2], types: Types) -> anyhow::Result<()> {
    anyhow::ensure!(
        *opened == types.encoded()?,
        "this port is open already with another type than {}",
        types.request.ty.name
    );
    Ok(())
}

/// What ROS gets to know of a request or an answer. reiny does not say when it was sent.
pub(crate) fn info(number: i64, writer: Gid, received: u64) -> rmw_service_info_t {
    rmw_service_info_t {
        source_timestamp: 0,
        received_timestamp: i64::try_from(received).unwrap_or(0),
        request_id: rmw_request_id_t {
            writer_guid: writer_guid(writer),
            sequence_number: number,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_latest_stay_open() {
        let open = Open::none();
        let mut open = lock(&open);
        let numbers: Vec<_> = (0..OPEN).map(|n| open.add(n).0).collect();
        assert!(numbers.is_sorted_by(|one, next| one < next));
        assert_eq!(open.add(OPEN).1, Some(0));
        assert_eq!(open.0.remove(&numbers[1]), Some(1));
        assert_eq!(open.add(OPEN + 1).1, None);
        assert_eq!(open.0.len(), OPEN);
    }
}
