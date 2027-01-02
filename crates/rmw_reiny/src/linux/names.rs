//! What a node may open: the topic table of its leaf, and what ROS creates without asking.

use reiny::bindings::{EndpointContract, ModuleBindings, PortKind};

use super::module::Settings;

/// Topics that every node opens by itself.
const ROSOUT: &str = "/rosout";
const PARAMETER_EVENTS: &str = "/parameter_events";
/// Services that every node offers below its own name.
const NODE_SERVICES: [&str; 7] = [
    "describe_parameters",
    "get_parameter_types",
    "get_parameters",
    "get_type_description",
    "list_parameters",
    "set_parameters",
    "set_parameters_atomically",
];

/// Where an endpoint of a node leads.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Route<'a> {
    /// A declared port of the leaf.
    Port(&'a str, &'a EndpointContract),
    /// A volatile topic outside the leaf's declared ports.
    Open,
    /// Nowhere: it works inside the node and never reaches the bus.
    Local,
}

/// What the node does with a name.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Publish,
    Subscribe,
    Serve,
    Call,
}

type Leaf<'a> = Option<(&'a Settings, &'a ModuleBindings)>;

/// The port that the leaf declares for `name`, its contract, and whether it is an output.
pub(crate) fn declared<'a>(
    leaf: Leaf<'a>,
    name: &str,
) -> Option<(&'a str, &'a EndpointContract, bool)> {
    let (settings, bindings) = leaf?;
    let port = settings.topics.get(name)?;
    if let Some(output) = bindings.outputs.get(port) {
        return Some((port, &output.contract, true));
    }
    let input = bindings.inputs.get(port)?;
    Some((port, &input.contract, false))
}

/// The place of a topic or service, or why the node may not open it. `node` is the full name of
/// the node. Without a leaf there is no bus.
pub(crate) fn route<'a>(
    leaf: Leaf<'a>,
    node: &str,
    name: &str,
    direction: Direction,
) -> Result<Route<'a>, String> {
    let (what, out, does) = match direction {
        Direction::Publish => ("topic", true, "publishes on"),
        Direction::Subscribe => ("topic", false, "subscribes to"),
        Direction::Serve => ("service", true, "offers"),
        Direction::Call => ("service", false, "calls"),
    };
    if let (Some((port, contract, output)), Some((settings, _))) = (declared(leaf, name), leaf) {
        let declares = format!("leaf `{}` declares", settings.name);
        if (contract.kind == PortKind::Rpc) != (what == "service") {
            return Err(format!("{declares} `{name}`, but not as a {what}"));
        }
        if output != out {
            let side = if output { "an output" } else { "an input" };
            return Err(format!(
                "{declares} {what} `{name}` as {side}, and the node {does} it"
            ));
        }
        return Ok(Route::Port(port, contract));
    }
    let open = leaf.is_some_and(|(settings, _)| settings.open_topics());
    let own = name
        .strip_prefix(node)
        .and_then(|rest| rest.strip_prefix('/'));
    let inside = match direction {
        Direction::Publish => name == ROSOUT || name == PARAMETER_EVENTS,
        Direction::Subscribe => name == PARAMETER_EVENTS || (open && name == ROSOUT),
        Direction::Serve => own.is_some_and(|own| NODE_SERVICES.contains(&own)),
        // It would wait for ever: no request arrives at a service inside the process.
        Direction::Call => false,
    };
    if inside {
        return Ok(Route::Local);
    }
    let refused = undeclared(leaf.map(|(settings, _)| settings), what, name);
    if open {
        return if what == "topic" {
            Ok(Route::Open)
        } else {
            Err(format!(
                "{refused}; `undeclared_topics: open` does not allow services or clients"
            ))
        };
    }
    Err(refused)
}

fn undeclared(leaf: Option<&Settings>, what: &str, name: &str) -> String {
    match leaf {
        Some(settings) => format!(
            "leaf `{}` does not declare {what} `{name}`: list it under `ros` in its main.yaml",
            settings.name
        ),
        None => format!(
            "{what} `{name}`: this process was not started by reiny from a leaf, so it may \
             neither publish nor subscribe nor call services on the bus"
        ),
    }
}

/// `name` as `rmw_validate_full_topic_name` has it.
pub(crate) fn is_full_name(name: &str) -> bool {
    name.len() <= 247
        && name
            .strip_prefix('/')
            .is_some_and(|path| path.split('/').all(is_token))
}

pub(crate) fn is_node_name(name: &str) -> bool {
    name.len() <= 255 && is_token(name)
}

pub(crate) fn is_node_namespace(name: &str) -> bool {
    name == "/" || name.len() <= 245 && is_full_name(name)
}

fn is_token(token: &str) -> bool {
    let word = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    token.bytes().all(word)
        && token
            .bytes()
            .next()
            .is_some_and(|byte| !byte.is_ascii_digit())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // tests may fail by panicking
mod tests {
    use super::*;

    fn topic<'a>(leaf: Leaf<'a>, name: &str, way: Direction) -> Result<Route<'a>, String> {
        route(leaf, "/n", name, way)
    }

    fn leaf() -> (Settings, ModuleBindings) {
        let settings = serde_json::from_value(serde_json::json!({
            "version": 1, "domain": "lab", "name": "demo/lidar", "bindings": "/b.json",
            "engine": "zenoh", "engine_config": null, "undeclared_topics": "strict",
            "topics": {"/scan": "scan", "/cmd": "cmd", "/enable": "enable",
                "/reset": "reset"},
        }));
        let stream = serde_json::json!({"type": "a.msg.B"});
        let bindings = serde_json::from_value(serde_json::json!({
            "version": 4, "namespace": "demo/lidar", "endpoint_namespace": "demo/lidar",
            "inputs": {
                "cmd": {"contract": stream, "sources": []},
                "reset": {"contract": {"type": "a.srv.C", "kind": "rpc", "response": "a.srv.D"},
                    "sources": []},
            },
            "outputs": {
                "scan": {"contract": stream},
                "enable": {"contract": {"type": "a.srv.C", "kind": "rpc", "response": "a.srv.D"}},
            },
        }));
        (settings.unwrap(), bindings.unwrap())
    }

    #[test]
    fn a_declared_topic_leads_to_its_port_in_its_direction_only() {
        let (settings, bindings) = leaf();
        let leaf = Some((&settings, &bindings));
        let port = |name, direction| match topic(leaf, name, direction) {
            Ok(Route::Port(port, _)) => Ok(port),
            Ok(Route::Local) => Ok("local"),
            Ok(Route::Open) => Ok("open"),
            Err(error) => Err(error),
        };
        assert_eq!(port("/scan", Direction::Publish), Ok("scan"));
        assert_eq!(port("/cmd", Direction::Subscribe), Ok("cmd"));
        for (name, direction) in [
            ("/scan", Direction::Subscribe),
            ("/cmd", Direction::Publish),
            ("/enable", Direction::Publish),
            ("/scan2", Direction::Publish),
            ("/demo/scan", Direction::Publish),
            ("/rosout", Direction::Subscribe),
        ] {
            let error = port(name, direction).unwrap_err();
            assert!(
                error.contains("demo/lidar") && error.contains(name),
                "{error}"
            );
        }
    }

    #[test]
    fn what_ros_opens_by_itself_stays_inside_with_and_without_a_leaf() {
        let (settings, bindings) = leaf();
        for leaf in [Some((&settings, &bindings)), None] {
            for (name, direction) in [
                ("/rosout", Direction::Publish),
                ("/parameter_events", Direction::Publish),
                ("/parameter_events", Direction::Subscribe),
            ] {
                assert_eq!(topic(leaf, name, direction), Ok(Route::Local));
            }
            let service = |name: &str| route(leaf, "/a/n", name, Direction::Serve);
            for name in NODE_SERVICES {
                let name = &format!("/a/n/{name}");
                assert_eq!(service(name), Ok(Route::Local));
                assert!(route(leaf, "/a/n", name, Direction::Call).is_err());
            }
            for name in NODE_SERVICES {
                // Only below the name of the node itself.
                for other in [
                    format!("/a/{name}"),
                    format!("/a/nn/{name}"),
                    format!("/a/n{name}"),
                ] {
                    assert!(service(&other).is_err(), "{other}");
                }
            }
            assert!(service("/a/n/reset").is_err());
        }
        let error = topic(None, "/scan", Direction::Publish).unwrap_err();
        assert!(error.contains("/scan") && error.contains("not started by reiny"));
    }

    #[test]
    fn a_declared_service_leads_to_its_port_in_its_direction_only() {
        let (mut settings, bindings) = leaf();
        let own = "/n/get_parameters";
        settings.topics.insert(own.into(), "enable".into());
        let leaf = Some((&settings, &bindings));
        let port = |name, direction| match topic(leaf, name, direction) {
            Ok(Route::Port(port, _)) => Ok(port),
            Ok(Route::Local) => Ok("local"),
            Ok(Route::Open) => Ok("open"),
            Err(error) => Err(error),
        };
        assert_eq!(port("/enable", Direction::Serve), Ok("enable"));
        assert_eq!(port("/reset", Direction::Call), Ok("reset"));
        assert_eq!(port(own, Direction::Serve), Ok("enable"));
        for (name, direction) in [
            ("/enable", Direction::Call),
            ("/reset", Direction::Serve),
            ("/scan", Direction::Serve),
            ("/cmd", Direction::Call),
            ("/other", Direction::Serve),
            ("/other", Direction::Call),
        ] {
            let error = port(name, direction).unwrap_err();
            assert!(
                error.contains("demo/lidar") && error.contains(name),
                "{error}"
            );
        }
    }

    #[test]
    fn a_declared_rosout_leads_to_the_bus() {
        let (mut settings, bindings) = leaf();
        settings.topics.insert("/rosout".into(), "scan".into());
        let route = topic(Some((&settings, &bindings)), "/rosout", Direction::Publish);
        assert!(matches!(route, Ok(Route::Port("scan", _))));
    }

    #[test]
    fn names_follow_the_ros_rules() {
        for name in ["/a", "/_a/b1", "/one__two"] {
            assert!(is_full_name(name), "{name}");
        }
        for name in [
            "", "/", "a", "//a", "/a/", "/1a", "/a b", "/a-b", "/~/a", "/{a}", "/\u{e9}",
        ] {
            assert!(!is_full_name(name), "{name}");
        }
        assert!(is_full_name(&format!("/{}", "a".repeat(246))));
        assert!(!is_full_name(&format!("/{}", "a".repeat(247))));
        assert!(is_node_name("talker_1") && !is_node_name("/talker") && !is_node_name(""));
        assert!(is_node_namespace("/") && is_node_namespace("/a/b") && !is_node_namespace(""));
    }
}
