//! Nodes, their graph guard condition, and guard conditions.

use std::ffi::{CString, c_char};
use std::sync::Arc;

use super::context::Context;
use super::ffi::{Fail, IDENTIFIER, Result, c_string, data, string};
use super::graph::{Endpoint, Graph, Registration, endpoint_type};
use super::module::Module;
use super::names;
use super::sys::{rmw_context_t, rmw_guard_condition_t, rmw_node_t, rmw_ret_t};
use super::waiting::Guard;

pub(crate) struct Node {
    /// `None` in a process that reiny did not start from a leaf.
    pub(crate) module: Option<&'static Module>,
    /// The namespace and name as one path.
    pub(crate) path: String,
    name: CString,
    namespace: CString,
    view: Arc<Graph>,
    _registered: Option<Registration>,
    /// Triggered by changes of the graph.
    graph: *mut rmw_guard_condition_t,
}

impl Node {
    pub(super) fn view(&self) -> &Graph {
        &self.view
    }

    pub(super) fn endpoint(
        &self,
        name: &str,
        way: names::Direction,
        qos: &super::sys::rmw_qos_profile_t,
        gid: [u8; 16],
    ) -> Option<Registration> {
        let module = self.module?;
        let (_, contract, _) = names::declared(Some(module.leaf()), name)?;
        self.typed_endpoint(name, &contract.type_name, way, qos, gid)
    }

    pub(super) fn typed_endpoint(
        &self,
        name: &str,
        type_name: &str,
        way: names::Direction,
        qos: &super::sys::rmw_qos_profile_t,
        gid: [u8; 16],
    ) -> Option<Registration> {
        let ty = endpoint_type(type_name, way)?;
        Some(self.view.add(
            self.path.clone(),
            Some(Endpoint {
                name: name.to_owned(),
                ty,
                way,
                qos: Some(Arc::new(super::qos::copy(qos))),
                gid,
            }),
        ))
    }
}

handle!(rmw_node_t, Node, "node");
handle!(rmw_guard_condition_t, Arc<Guard>, "guard condition");

fn new_guard(context: *mut rmw_context_t) -> *mut rmw_guard_condition_t {
    Box::into_raw(Box::new(rmw_guard_condition_t {
        implementation_identifier: IDENTIFIER.as_ptr(),
        data: Box::into_raw(Box::new(Arc::new(Guard::default()))).cast(),
        context,
    }))
}

/// # Safety
/// `guard` was made by [`new_guard`] and is not used after this. A wait on it goes on with its
/// own share of the state.
unsafe fn drop_guard(guard: *mut rmw_guard_condition_t) {
    // SAFETY: both boxes were made in `new_guard` and are given up by the caller.
    unsafe {
        let guard = Box::from_raw(guard);
        drop(Box::from_raw(guard.data.cast::<Arc<Guard>>()));
    }
}

exports! {
    fn rmw_create_node(
        context: *mut rmw_context_t,
        name: *const c_char,
        namespace: *const c_char,
    ) -> *mut rmw_node_t {
        // SAFETY: the pointers are null or what the ROS header asks for.
        let (running, name, namespace) = unsafe {(
            Context::running(context)?,
            string(name, "node name")?,
            string(namespace, "node namespace")?,
        )};
        if !names::is_node_name(name) {
            return Err(Fail::invalid(format!("invalid node name `{name}`")));
        }
        if !names::is_node_namespace(namespace) {
            return Err(Fail::invalid(format!("invalid node namespace `{namespace}`")));
        }
        let path = format!("{}/{name}", namespace.trim_end_matches('/'));
        let view = running.module.map_or(&running.terminal_graph, |module| &module.graph).clone();
        let graph = new_guard(context);
        // SAFETY: the guard was created above and is live.
        view.guard(unsafe { data(graph)? });
        let registered = running.module.map(|_| view.add(path.clone(), None));
        let node = Box::new(Node {
            module: running.module,
            path,
            view,
            _registered: registered,
            name: c_string(name)?,
            namespace: c_string(namespace)?,
            graph,
        });
        Ok(Box::into_raw(Box::new(rmw_node_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            name: node.name.as_ptr(),
            namespace_: node.namespace.as_ptr(),
            data: Box::into_raw(node).cast(),
            context,
        })))
    }

    fn rmw_destroy_node(node: *mut rmw_node_t) -> rmw_ret_t {
        // SAFETY: null or a live node, which the caller gives up with this call.
        unsafe {
            data(node)?;
            let node = Box::from_raw(node);
            let node = Box::from_raw(node.data.cast::<Node>());
            drop_guard(node.graph);
        }
        Ok(())
    }

    fn rmw_node_get_graph_guard_condition(
        node: *const rmw_node_t,
    ) -> *const rmw_guard_condition_t {
        // SAFETY: null or a live node.
        Ok(unsafe { data(node)? }.graph.cast_const())
    }

    fn rmw_create_guard_condition(context: *mut rmw_context_t) -> *mut rmw_guard_condition_t {
        // SAFETY: null or a context.
        unsafe { Context::running(context)? };
        Ok(new_guard(context))
    }

    fn rmw_destroy_guard_condition(guard: *mut rmw_guard_condition_t) -> rmw_ret_t {
        // SAFETY: null or a live guard condition, which the caller gives up with this call.
        unsafe {
            data(guard)?;
            drop_guard(guard);
        }
        Ok(())
    }

    fn rmw_trigger_guard_condition(guard: *const rmw_guard_condition_t) -> rmw_ret_t {
        // SAFETY: null or a live guard condition.
        unsafe { data(guard)? }.trigger();
        Ok(())
    }
}

/// The node behind `node`, whose endpoint is to be created or destroyed.
///
/// # Safety
/// `node` is null or a live node, which outlives `'a`.
pub(crate) unsafe fn node<'a>(node: *const rmw_node_t) -> Result<&'a Node> {
    // SAFETY: passed on.
    unsafe { data(node) }
}
