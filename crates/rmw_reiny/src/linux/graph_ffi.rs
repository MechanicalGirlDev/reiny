//! Allocate graph results with the same ROS allocator that will finalize them.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::c_char;
use std::sync::OnceLock;

use reiny_rmw_sys::RosLibrary;

use super::ffi::{Fail, Result, c_string, data, present, put, reset_error, ros, string};
use super::graph::{Entry, split_node};
use super::module::Module;
use super::names::Direction::{self, Call, Publish, Serve, Subscribe};
use super::sys::{self, rmw_node_t, rmw_ret_t};

type Allocator = *mut sys::rcutils_allocator_t;
type Names = sys::rcutils_string_array_t;
type Types = sys::rmw_names_and_types_t;
type Infos = sys::rmw_topic_endpoint_info_array_t;
type Init<T> = unsafe extern "C" fn(*mut T, usize, Allocator) -> rmw_ret_t;
type TypesFini = unsafe extern "C" fn(*mut Types) -> rmw_ret_t;
type InfosFini = unsafe extern "C" fn(*mut Infos, Allocator) -> rmw_ret_t;

struct Helpers(Init<Types>, TypesFini, Init<Infos>, InfosFini);

fn helpers() -> Result<&'static Helpers> {
    const _: Init<Types> = sys::rmw_names_and_types_init;
    const _: TypesFini = sys::rmw_names_and_types_fini;
    const _: Init<Infos> = sys::rmw_topic_endpoint_info_array_init_with_size;
    const _: InfosFini = sys::rmw_topic_endpoint_info_array_fini;
    static HELPERS: OnceLock<std::result::Result<Helpers, String>> = OnceLock::new();
    HELPERS
        .get_or_init(|| {
            // SAFETY: these Jazzy symbols have the types checked above; the calling ROS has loaded librmw.
            let load = || unsafe {
                let rmw = RosLibrary::open("librmw.so")?;
                Ok::<_, reiny_rmw_sys::LoadError>(Helpers(
                    rmw.symbol(c"rmw_names_and_types_init")?,
                    rmw.symbol(c"rmw_names_and_types_fini")?,
                    rmw.symbol(c"rmw_topic_endpoint_info_array_init_with_size")?,
                    rmw.symbol(c"rmw_topic_endpoint_info_array_fini")?,
                ))
            };
            load().map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(Fail::error)
}

fn checked(code: rmw_ret_t) -> Result<()> {
    if code == sys::RMW_RET_OK {
        return Ok(());
    }
    reset_error();
    Err(Fail {
        code,
        text: "ROS could not allocate a graph result".into(),
    })
}

fn duplicate(text: &str, allocator: &sys::rcutils_allocator_t) -> Result<*mut c_char> {
    let text = c_string(text)?;
    // SAFETY: allocator and its lifetime are those of the containing ROS result.
    let copy = unsafe {
        (ros()?.rcutils_strdup)(text.as_ptr(), sys::rcutils_allocator_t { ..*allocator })
    };
    if copy.is_null() {
        return Err(Fail {
            code: sys::RMW_RET_BAD_ALLOC,
            text: "could not copy a graph string".into(),
        });
    }
    Ok(copy)
}

// SAFETY: a zero-initialized or live array, and a valid allocator.
unsafe fn strings(
    to: &mut Names,
    from: &[&str],
    allocator: &sys::rcutils_allocator_t,
) -> Result<()> {
    let ros = ros()?;
    // SAFETY: the destination and allocator satisfy this function's contract.
    checked(unsafe { (ros.rcutils_string_array_init)(to, from.len(), allocator) })?;
    for (i, text) in from.iter().enumerate() {
        // SAFETY: ROS initialized the array with exactly this many entries.
        unsafe { to.data.add(i).write(duplicate(text, allocator)?) };
    }
    Ok(())
}

// SAFETY: node is null or live; output arrays are writable or null.
unsafe fn nodes(
    node: *const rmw_node_t,
    names: *mut Names,
    spaces: *mut Names,
    enclaves: Option<*mut Names>,
) -> Result<()> {
    // SAFETY: the node is null or live by the caller's contract.
    let entries = unsafe { data(node)? }.view().entries();
    let mut columns = [
        (names, Vec::new()),
        (spaces, Vec::new()),
        (enclaves.unwrap_or_default(), Vec::new()),
    ];
    let n = if enclaves.is_some() { 3 } else { 2 };
    let columns = &mut columns[..n];
    for (i, (array, _)) in columns.iter().enumerate() {
        present(*array, "node names output")?;
        if columns[..i].iter().any(|(previous, _)| previous == array)
            // SAFETY: output arrays are writable and the pointer is not null.
            || unsafe { !(**array).data.is_null() || (**array).size != 0 }
        {
            return Err(Fail::invalid(
                "node names outputs must be distinct and zero-initialized",
            ));
        }
    }
    let nodes: BTreeSet<_> = entries
        .iter()
        .filter(|e| e.endpoint.is_none())
        .map(|e| &e.node)
        .collect();
    if nodes.is_empty() {
        return Ok(());
    }
    for path in nodes {
        let (space, name) = split_node(path);
        columns[0].1.push(name);
        columns[1].1.push(space);
        if n == 3 {
            columns[2].1.push("/");
        }
    }
    let ros = ros()?;
    // SAFETY: outputs were checked; ROS uses its default allocator for node name arrays.
    let allocator = unsafe { (ros.rcutils_get_default_allocator)() };
    for (i, (to, from)) in columns.iter().enumerate() {
        // SAFETY: distinct, zero-initialized outputs with a live default allocator.
        if let Err(error) = unsafe { strings(&mut **to, from, &allocator) } {
            for (array, _) in &columns[..=i] {
                // SAFETY: each destination was initialized or is still zeroed.
                unsafe { (ros.rcutils_string_array_fini)(*array) };
            }
            return Err(error);
        }
    }
    Ok(())
}

// SAFETY: outputs and allocator are null or valid; a by-node filter contains live C strings.
unsafe fn types(
    node: *const rmw_node_t,
    allocator: Allocator,
    result: *mut Types,
    ways: &[Direction],
    filter: Option<(*const c_char, *const c_char)>,
) -> Result<()> {
    // SAFETY: the node is null or live by the caller's contract.
    let entries = unsafe { data(node)? }.view().entries();
    present(allocator, "allocator")?;
    // SAFETY: the output is null or writable.
    let output = unsafe { result.as_mut() }.ok_or_else(|| Fail::invalid("null names and types"))?;
    if !output.types.is_null() || !output.names.data.is_null() || output.names.size != 0 {
        return Err(Fail::invalid("names and types must be zero-initialized"));
    }
    let filter = filter
        // SAFETY: either null (checked by string) or live C strings.
        .map(|(name, space)| unsafe {
            Ok::<_, Fail>((string(space, "node namespace")?, string(name, "node name")?))
        })
        .transpose()?;
    if let Some(identity) = filter
        && !entries.iter().any(|e| split_node(&e.node) == identity)
    {
        return Err(Fail {
            code: sys::RMW_RET_NODE_NAME_NON_EXISTENT,
            text: "node is not in the graph".into(),
        });
    }
    let mut names = BTreeMap::<_, BTreeSet<_>>::new();
    for Entry { node, endpoint } in &entries {
        if let Some(e) = endpoint
            && ways.contains(&e.way)
            && filter.is_none_or(|f| split_node(node) == f)
        {
            names
                .entry(e.name.as_str())
                .or_default()
                .insert(e.ty.as_str());
        }
    }
    if names.is_empty() {
        return Ok(());
    }
    let Helpers(init, fini, ..) = helpers()?;
    // SAFETY: the output is zero-initialized and the allocator is live.
    unsafe { checked(init(output, names.len(), allocator))? };
    for (i, (name, types)) in names.into_iter().enumerate() {
        // SAFETY: ROS allocated a slot for each iteration with this allocator.
        let fill = || unsafe {
            output
                .names
                .data
                .add(i)
                .write(duplicate(name, &*allocator)?);
            strings(
                &mut *output.types.add(i),
                &types.into_iter().collect::<Vec<_>>(),
                &*allocator,
            )
        };
        if let Err(error) = fill() {
            // SAFETY: only initialized members are non-null, and ROS frees them.
            unsafe { fini(output) };
            return Err(error);
        }
    }
    Ok(())
}

// SAFETY: standard graph ABI pointers, checked for null; output is writable.
unsafe fn infos(
    node: *const rmw_node_t,
    allocator: Allocator,
    topic: *const c_char,
    result: *mut Infos,
    way: Direction,
) -> Result<()> {
    // SAFETY: these pointers are null or live by the caller's contract.
    let (observer, topic) = unsafe { (data(node)?, string(topic, "topic")?) };
    // A remote open topic can share the spelling of a declared local name but is not wired to it.
    let local_only = observer
        .module
        .is_some_and(|module| module.settings.topics.contains_key(topic));
    let entries = observer.view().visible_entries(local_only);
    present(allocator, "allocator")?;
    // SAFETY: the output is null or writable.
    let output =
        unsafe { result.as_mut() }.ok_or_else(|| Fail::invalid("null endpoint info array"))?;
    if output.size != 0 || !output.info_array.is_null() {
        return Err(Fail::invalid(
            "endpoint info array must be zero-initialized",
        ));
    }
    let mut endpoints: Vec<_> = entries
        .iter()
        .filter_map(|entry| {
            let e = entry.endpoint.as_ref()?;
            (e.way == way && e.name == topic).then_some((&entry.node, e))
        })
        .collect();
    if endpoints.is_empty() {
        return Ok(());
    }
    endpoints.sort_unstable_by_key(|(node, e)| (*node, &e.ty, e.gid));
    let Helpers(_, _, init, fini) = helpers()?;
    // SAFETY: the output is zero-initialized and the allocator is live.
    unsafe { checked(init(output, endpoints.len(), allocator))? };
    for (i, (node, e)) in endpoints.into_iter().enumerate() {
        let (space, name) = split_node(node);
        // SAFETY: ROS allocated a slot for each iteration with this allocator.
        let fill = || unsafe {
            let slot = &mut *output.info_array.add(i);
            slot.node_name = duplicate(name, &*allocator)?;
            slot.node_namespace = duplicate(space, &*allocator)?;
            slot.topic_type = duplicate(&e.ty, &*allocator)?;
            slot.endpoint_gid = e.gid;
            slot.endpoint_type = if way == Publish {
                sys::RMW_ENDPOINT_PUBLISHER
            } else {
                sys::RMW_ENDPOINT_SUBSCRIPTION
            };
            slot.qos_profile = e.qos.as_deref().map_or_else(
                || sys::rmw_qos_profile_t {
                    history: sys::RMW_QOS_POLICY_HISTORY_UNKNOWN,
                    reliability: sys::RMW_QOS_POLICY_RELIABILITY_UNKNOWN,
                    durability: sys::RMW_QOS_POLICY_DURABILITY_UNKNOWN,
                    liveliness: sys::RMW_QOS_POLICY_LIVELINESS_UNKNOWN,
                    ..std::mem::zeroed()
                },
                super::qos::copy,
            );
            Ok(())
        };
        if let Err(error) = fill() {
            // SAFETY: only initialized members are non-null, and ROS frees them.
            unsafe { fini(output, allocator) };
            return Err(error);
        }
    }
    Ok(())
}

exports! {
    fn rmw_get_node_names(node: *const rmw_node_t, names: *mut Names, namespaces: *mut Names) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
        unsafe { nodes(node, names, namespaces, None) }
    }
    fn rmw_get_node_names_with_enclaves(node: *const rmw_node_t, names: *mut Names, namespaces: *mut Names, enclaves: *mut Names) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
        unsafe { nodes(node, names, namespaces, Some(enclaves)) }
    }
    fn rmw_get_topic_names_and_types(node: *const rmw_node_t, allocator: Allocator, _no_demangle: bool, out: *mut Types) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
        unsafe { types(node, allocator, out, &[Publish, Subscribe], None) }
    }
    fn rmw_get_service_names_and_types(node: *const rmw_node_t, allocator: Allocator, out: *mut Types) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
        unsafe { types(node, allocator, out, &[Serve], None) }
    }
}

macro_rules! by_node {
    ($name:ident, $way:ident $(, $raw:ident)?) => {
        exports! {
            fn $name(node: *const rmw_node_t, allocator: Allocator, name: *const c_char, space: *const c_char, $($raw: bool,)? out: *mut Types) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
                unsafe { types(node, allocator, out, &[$way], Some((name, space))) }
            }
        }
    };
}
by_node!(
    rmw_get_publisher_names_and_types_by_node,
    Publish,
    _no_demangle
);
by_node!(
    rmw_get_subscriber_names_and_types_by_node,
    Subscribe,
    _no_demangle
);
by_node!(rmw_get_service_names_and_types_by_node, Serve);
by_node!(rmw_get_client_names_and_types_by_node, Call);

macro_rules! by_topic {
    ($name:ident, $way:ident) => {
        exports! {
            fn $name(node: *const rmw_node_t, allocator: Allocator, topic: *const c_char, _no_mangle: bool, out: *mut Infos) -> rmw_ret_t {
        // SAFETY: pointers have the types and lifetimes specified by the RMW ABI.
                unsafe { infos(node, allocator, topic, out, $way) }
            }
        }
    };
}
by_topic!(rmw_get_publishers_info_by_topic, Publish);
by_topic!(rmw_get_subscriptions_info_by_topic, Subscribe);

macro_rules! count {
    ($name:ident, $way:ident, $local:expr, $service:literal) => {
        exports! {
            fn $name(node: *const rmw_node_t, name: *const c_char, count: *mut usize) -> rmw_ret_t {
                // Preserve bound-port matching counts used by existing nodes. Graph aliases
                // describe endpoints, not which other ports a local endpoint is wired to.
                // SAFETY: live or null handles and strings by the RMW ABI.
                let (node, name) = unsafe { (data(node)?, string(name, "name")?) };
                let n = if let Some(module) = node.module && module.declared(name, $service).is_some() {
                    $local(module, name)
                } else {
                    node.view().entries().iter().filter(|entry| entry.endpoint.as_ref()
                        .is_some_and(|e| e.way == $way && e.name == name)).count()
                };
                // SAFETY: null (checked by put) or writable by the RMW ABI.
                unsafe { put(count, "count", n) }
            }
        }
    };
}
count!(
    rmw_count_publishers,
    Publish,
    Module::count_publishers,
    false
);
count!(
    rmw_count_subscribers,
    Subscribe,
    Module::count_subscriptions,
    false
);
count!(rmw_count_clients, Call, Module::count_clients, true);
count!(rmw_count_services, Serve, Module::count_servers, true);
