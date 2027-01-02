//! A read-only view of existing reiny presence, and this process's live ROS handles.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};

use reiny::engine::{Engine, Key, LAUNCH_CHUNK, Presence, SERVICE_CHUNK, SUB_CHUNK};
use reiny_engine_zenoh::{
    Zenoh, ZenohOptions, ZenohSource,
    zenoh::{self, Wait},
};

use super::names::{self, Direction};
use super::sys::rmw_qos_profile_t;
use super::waiting::{Guard, lock};

#[derive(Clone)]
pub(super) struct Entry {
    pub node: String,
    pub endpoint: Option<Endpoint>,
}

#[derive(Clone)]
pub(super) struct Endpoint {
    pub name: String,
    pub ty: String,
    pub way: Direction,
    pub qos: Option<Arc<rmw_qos_profile_t>>,
    pub gid: [u8; 16],
}

#[derive(Default)]
struct State {
    remote: HashMap<Key, Entry>,
    local: BTreeMap<u64, Entry>,
    guards: Vec<Weak<Guard>>,
    next: u64,
}

impl State {
    fn changed(&mut self) {
        self.guards.retain(|weak| {
            weak.upgrade().is_some_and(|guard| {
                guard.trigger();
                true
            })
        });
    }
}

#[derive(Default)]
pub(super) struct Graph {
    state: Arc<Mutex<State>>,
    watches: Mutex<Vec<reiny::engine::Guard>>,
    // Watches must be dropped before their engine.
    _engine: Option<Arc<dyn Engine>>,
}

impl Graph {
    pub(super) fn terminal() -> anyhow::Result<Self> {
        let Some(domain) = std::env::var_os("REINY_DOMAIN") else {
            return Ok(Self::default());
        };
        let domain = domain
            .into_string()
            .map_err(|_| anyhow::anyhow!("REINY_DOMAIN is not UTF-8"))?;
        Key::launch(&domain, None).validate()?;
        let mut options = ZenohOptions::default();
        if std::env::var_os("ZENOH_CONFIG").is_some() {
            options.source = Some(ZenohSource::Env);
        }
        let session = zenoh::open(options.zenoh_config()?)
            .wait()
            .map_err(anyhow::Error::msg)?;
        let engine: Arc<dyn Engine> = Arc::new(Zenoh::from_session(session));
        let graph = Self {
            _engine: Some(Arc::clone(&engine)),
            ..Self::default()
        };
        graph.watch(engine.as_ref(), &domain, None)?;
        Ok(graph)
    }

    pub(super) fn watch_managed(module: &'static super::module::Module) {
        if let Err(error) = std::thread::Builder::new()
            .name("rmw_reiny-graph-start".into())
            .spawn(move || {
                let own = &module.bindings.endpoint_namespace;
                if let Err(error) =
                    module
                        .graph
                        .watch(module.engine.as_ref(), module.context.domain(), Some(own))
                {
                    tracing::warn!("cannot watch the ROS graph: {error:#}");
                }
            })
        {
            tracing::warn!("cannot start ROS graph discovery: {error}");
        }
    }

    fn watch(&self, engine: &dyn Engine, domain: &str, own: Option<&str>) -> anyhow::Result<()> {
        let all = Key::all(domain);
        let (send, recv) = std::sync::mpsc::channel();
        let (state, own) = (Arc::clone(&self.state), own.map(str::to_owned));
        // A graph reader or a slow ROS guard cannot hold up a transport callback (including stop).
        std::thread::Builder::new()
            .name("rmw_reiny-graph".into())
            .spawn(move || {
                for event in recv {
                    let mut state = lock(&state);
                    let changed = match event {
                        Presence::Joined(key) => {
                            if key.source == own || state.remote.contains_key(&key) {
                                continue;
                            }
                            let Some(entry) = projected(&key) else {
                                continue;
                            };
                            state.remote.insert(key, entry);
                            true
                        }
                        Presence::Left(key) => state.remote.remove(&key).is_some(),
                    };
                    if changed {
                        state.changed();
                    }
                }
            })?;
        for pattern in [
            Key::launch(domain, None),
            all.clone(),
            all.with_chunk(SUB_CHUNK),
            all.with_chunk(SERVICE_CHUNK),
        ] {
            let send = send.clone();
            let watch = engine.watch_alive(
                &pattern,
                Box::new(move |event| {
                    let _ = send.send(event);
                }),
            )?;
            lock(&self.watches).push(watch);
        }
        Ok(())
    }

    pub(super) fn entries(&self) -> Vec<Entry> {
        self.visible_entries(false)
    }

    pub(super) fn visible_entries(&self, local_only: bool) -> Vec<Entry> {
        let state = lock(&self.state);
        state
            .local
            .values()
            .chain(
                (!local_only)
                    .then_some(state.remote.values())
                    .into_iter()
                    .flatten(),
            )
            .cloned()
            .collect()
    }

    /// An open publisher's topic is undeclared here, so all local subscriptions to it are open.
    pub(super) fn local_subscriptions(&self, topic: &str) -> usize {
        lock(&self.state)
            .local
            .values()
            .filter_map(|entry| entry.endpoint.as_ref())
            .filter(|endpoint| endpoint.way == Direction::Subscribe && endpoint.name == topic)
            .count()
    }

    pub(super) fn guard(&self, guard: &Arc<Guard>) {
        let mut state = lock(&self.state);
        state.guards.retain(|previous| previous.strong_count() != 0);
        state.guards.push(Arc::downgrade(guard));
    }

    pub(super) fn add(&self, node: String, endpoint: Option<Endpoint>) -> Registration {
        let mut state = lock(&self.state);
        let id = state.next;
        state.next += 1;
        state.local.insert(id, Entry { node, endpoint });
        state.changed();
        Registration(Arc::clone(&self.state), id)
    }
}

pub(super) struct Registration(Arc<Mutex<State>>, u64);

impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = lock(&self.0);
        state.local.remove(&self.1);
        state.changed();
    }
}

pub(super) fn split_node(path: &str) -> (&str, &str) {
    let (namespace, name) = path.rsplit_once('/').unwrap_or(("", path));
    (if namespace.is_empty() { "/" } else { namespace }, name)
}

pub(super) fn endpoint_type(ty: &str, way: Direction) -> Option<String> {
    let service = matches!(way, Direction::Serve | Direction::Call);
    let ty = if service {
        ty.strip_suffix("_Request")?
    } else {
        ty
    };
    let ros = reiny_ros_map::ros_name(ty).ok()?;
    (!service || !ros.contains("/msg/")).then_some(ros)
}

fn projected(key: &Key) -> Option<Entry> {
    let source = key.source.as_deref()?;
    let node = format!("/{source}").replace('-', "_");
    let (namespace, name) = split_node(&node);
    if !names::is_node_name(name) || !names::is_node_namespace(namespace) {
        return None;
    }
    let ty = key.ty.as_deref()?;
    if ty == LAUNCH_CHUNK {
        return Some(Entry {
            node,
            endpoint: None,
        });
    }
    let port = key.port()?;
    let name = if port.starts_with('.') {
        super::open::ros_name(port)?
    } else {
        format!("{node}/{port}").replace('-', "_")
    };
    if !names::is_full_name(&name) {
        return None;
    }
    let way = match key.chunk.as_deref() {
        None => Direction::Publish,
        Some(SUB_CHUNK) => Direction::Subscribe,
        Some(SERVICE_CHUNK) => Direction::Serve,
        _ => return None,
    };
    let ty = endpoint_type(ty, way)?;
    Some(Entry {
        node,
        endpoint: Some(Endpoint {
            name,
            ty,
            way,
            qos: None,
            gid: super::ports::gid(source, port),
        }),
    })
}

#[cfg(test)]
#[path = "graph_tests.rs"]
mod tests;
