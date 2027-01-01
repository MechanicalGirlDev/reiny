//! The reiny RPC ports behind the services and clients of the node, which stay open like the ports
//! of topics.
//!
//! A service can move a motor: a request is sent once and handed to the node once, never again by
//! itself. ROS knows no failed call, so what reiny reports as one (no server, a busy one, an
//! error, no answer in time) is logged here, and the ROS client sees no answer. Whatever can wait
//! for the network runs on the thread of the module, not on that of the node.

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use reiny::encoded::EncodedType;
use reiny::engine::{Guard, Key};
use reiny::{DeclaredRequest, DeclaredRpcClient};
use tokio::sync::{Semaphore, oneshot};
use tokio::task::AbortHandle;

use super::ffi::{Result, present};
use super::message::{Message, MessageType};
use super::module::Module;
use super::ports::{Gid, describe, gid, now};
use super::sys::{rmw_request_id_t, rmw_service_info_t, rosidl_service_type_support_t};
use super::waiting::{Queue, lock};

/// How many requests of one client or service may be open: as many as wait in a reiny server.
pub(crate) const OPEN: usize = 256;
/// ROS has no limit for a call, and a client that gives up does not say so here.
const PATIENCE: Duration = Duration::from_hours(1);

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
        // SAFETY: a live type support. It names those of its two messages, in C and in C++.
        unsafe {
            Ok(Self {
                request: Message::of((*support).request_typesupport)?,
                response: Message::of((*support).response_typesupport)?,
            })
        }
    }

    fn encoded(self) -> anyhow::Result<[EncodedType; 2]> {
        let of = |ty: &MessageType| {
            let version = reiny_core::SCHEMA_FINGERPRINT_VERSION;
            EncodedType::new(&ty.name, version, ty.fingerprint)
        };
        Ok([of(self.request.ty)?, of(self.response.ty)?])
    }
}

/// An RPC client of the leaf, with the types that it was opened with.
pub(crate) type TypedClient = ([EncodedType; 2], Arc<DeclaredRpcClient>);

/// Numbered entries, of which only the latest [`OPEN`] are kept.
pub(crate) struct Open<T> {
    last: i64,
    entries: BTreeMap<i64, T>,
}

impl<T> Open<T> {
    fn none() -> Mutex<Self> {
        let entries = BTreeMap::new();
        Mutex::new(Self { last: 0, entries })
    }

    /// Add what `entry` makes of its number. Returns the number, and the oldest entry if it had
    /// to go.
    fn add(&mut self, entry: impl FnOnce(i64) -> T) -> (i64, Option<T>) {
        self.last += 1;
        self.entries.insert(self.last, entry(self.last));
        let full = self.entries.len() > OPEN;
        let oldest = full.then(|| self.entries.pop_first()).flatten();
        (self.last, oldest.map(|(_, entry)| entry))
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
        let (number, oldest) = lock(&self.taken).add(|_| request);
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
        let mut taken = lock(&self.taken);
        let known = (1..=taken.last).contains(&number);
        (taken.entries.remove(&number), known)
    }
}

/// One RPC server of the leaf, and the service of the node that gets its requests now.
pub(crate) struct ServerPort {
    types: [EncodedType; 2],
    current: Arc<Mutex<Option<Arc<Requests>>>>,
    _schemas: [Guard; 2],
}

impl ServerPort {
    /// End the service. What it has not answered gets no answer: its callers are told so.
    pub(crate) fn leave(&self, module: &'static Module) {
        if let Some(requests) = lock(&self.current).take() {
            requests.room.close();
            module.runtime.spawn(async move { drop(requests) });
        }
    }
}

/// The calls of one client of the node.
pub(crate) struct Calls {
    /// The RPC client of the leaf, which all clients of the node for this service share.
    port: Arc<DeclaredRpcClient>,
    pub(crate) gid: Gid,
    open: Mutex<Open<AbortHandle>>,
    /// Ends when the latest request is on its way: they go out in the order of the calls.
    sent: Mutex<Option<oneshot::Receiver<()>>>,
    /// Number, payload and time of arrival.
    pub(crate) answers: Arc<Queue<(i64, Vec<u8>, u64)>>,
    failed: AtomicU64,
}

impl Calls {
    /// Send a request once. Returns its number.
    pub(crate) fn send(self: &Arc<Self>, module: &'static Module, payload: Vec<u8>) -> i64 {
        // Held until the call is in the table: its answer looks there.
        let mut open = lock(&self.open);
        let (sending, sent) = oneshot::channel::<()>();
        let before = lock(&self.sent).replace(sent);
        let (number, oldest) = open.add(|number| {
            let calls = Arc::clone(self);
            let call = module.runtime.spawn(async move {
                if let Some(before) = before {
                    // An error says the same: its sender is gone.
                    let _ = before.await;
                }
                let mut call = std::pin::pin!(calls.port.call_with_timeout(payload, PATIENCE));
                // reiny sends with the first poll.
                let first = poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
                drop(sending);
                let answer = match first {
                    Poll::Ready(answer) => answer,
                    Poll::Pending => call.await,
                };
                lock(&calls.open).entries.remove(&number);
                match answer {
                    Ok(payload) => calls.answers.push((number, payload, now())),
                    Err(error) => calls.unanswered(&error),
                }
            });
            call.abort_handle()
        });
        if let Some(oldest) = oldest {
            // The server may still carry it out. Only the answer is given up.
            oldest.abort();
            self.unanswered(&format!("the oldest of {OPEN} open requests is given up"));
        }
        number
    }

    /// The 1st, 2nd, 4th, 8th... time: a node may ask again and again.
    fn unanswered(&self, why: &dyn std::fmt::Display) {
        let count = self.failed.fetch_add(1, Ordering::Relaxed) + 1;
        if count.is_power_of_two() {
            tracing::warn!(count, "a service call gets no answer: {why}");
        }
    }

    /// Forget every open call. An answer that still comes is dropped by reiny.
    pub(crate) fn abandon(&self) {
        for call in lock(&self.open).entries.values() {
            call.abort();
        }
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
                    current.is_none(),
                    "this leaf offers the service already, and each request has one receiver"
                );
                *current = Some(Arc::clone(&requests));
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
        let mut server = self.context.raw_rpc_server(port, &request, &response)?;
        let namespace = &self.bindings.endpoint_namespace;
        let key = Key::output(self.context.domain(), namespace, port, request.type_name());
        let current = Arc::new(Mutex::new(Some(first)));
        let serving = Arc::clone(&current);
        self.runtime.spawn(async move {
            while let Some(request) = server.recv().await {
                let received = now();
                let requests = lock(&serving).clone();
                if let Some(requests) = requests
                    && let Ok(room) = requests.room.acquire().await
                {
                    room.forget();
                    requests.next.push((request, received));
                } else if let Err(error) = request.reply_err("the service is closed").await {
                    tracing::warn!("cannot refuse a request: {error:#}");
                }
            }
            // To drop it is to close the port.
            std::future::pending::<()>().await;
        });
        Ok(ServerPort {
            types: [request, response],
            current,
            _schemas: [
                describe(self.engine.as_ref(), &key, types.request.ty)?,
                describe(self.engine.as_ref(), &key, types.response.ty)?,
            ],
        })
    }

    /// Open the input `port` of this leaf for one client of the node.
    pub(crate) fn caller(&'static self, port: &str, types: Types) -> anyhow::Result<Arc<Calls>> {
        static CLIENTS: AtomicU64 = AtomicU64::new(0);

        let client = {
            let mut clients = lock(&self.ports.clients);
            if !clients.contains_key(port) {
                let [request, response] = types.encoded()?;
                let client = self.context.raw_rpc_client(port, &request, &response)?;
                clients.insert(port.to_owned(), ([request, response], Arc::new(client)));
            }
            let (opened, client) = &clients[port];
            check(opened, types)?;
            Arc::clone(client)
        };
        self.announce_when_complete()?;
        let number = CLIENTS.fetch_add(1, Ordering::Relaxed);
        let namespace = &self.bindings.endpoint_namespace;
        Ok(Arc::new(Calls {
            port: client,
            gid: gid(namespace, &format!("{port}/clients/{number}")),
            open: Open::none(),
            sent: Mutex::default(),
            answers: Arc::new(Queue::new(OPEN)),
            failed: AtomicU64::new(0),
        }))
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
        let served = servers.get(port);
        served.map_or(0, |served| usize::from(lock(&served.current).is_some()))
    }

    /// How many clients the declared `service` has. Who calls a server is not known: it is one,
    /// as for the readers of a topic.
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
        client.map_or(0, |(_, client)| Arc::strong_count(client) - 1)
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
pub(crate) fn info(number: i64, writer_guid: Gid, received: u64) -> rmw_service_info_t {
    rmw_service_info_t {
        source_timestamp: 0,
        received_timestamp: i64::try_from(received).unwrap_or(0),
        request_id: rmw_request_id_t {
            writer_guid,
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
        let limit = i64::try_from(OPEN).unwrap_or(0);
        for number in 1..=limit {
            assert_eq!(open.add(|number| number), (number, None));
        }
        assert_eq!(open.add(|number| number), (limit + 1, Some(1)));
        assert_eq!(open.entries.remove(&2), Some(2));
        assert_eq!(open.add(|number| number), (limit + 2, None));
        assert_eq!(open.entries.len(), OPEN);
    }
}
