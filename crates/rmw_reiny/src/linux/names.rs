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
    /// Nowhere: it works inside the node and never reaches the bus.
    Local,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Publish,
    Subscribe,
}

/// The place of a topic, or why the node may not open it. Without a leaf there is no bus.
pub(crate) fn topic<'a>(
    leaf: Option<(&'a Settings, &'a ModuleBindings)>,
    name: &str,
    direction: Direction,
) -> Result<Route<'a>, String> {
    let declared = leaf.and_then(|(settings, bindings)| {
        Some((settings, bindings, settings.topics.get(name)?.as_str()))
    });
    if let Some((settings, bindings, port)) = declared {
        let (found, way) = match direction {
            Direction::Publish => (
                bindings.outputs.get(port).map(|output| &output.contract),
                "an input, and the node publishes on it",
            ),
            Direction::Subscribe => (
                bindings.inputs.get(port).map(|input| &input.contract),
                "an output, and the node subscribes to it",
            ),
        };
        let leaf = &settings.name;
        let contract =
            found.ok_or_else(|| format!("leaf `{leaf}` declares topic `{name}` as {way}"))?;
        if contract.kind != PortKind::Stream {
            return Err(format!("leaf `{leaf}` declares `{name}` as a service"));
        }
        return Ok(Route::Port(port, contract));
    }
    if name == PARAMETER_EVENTS || name == ROSOUT && direction == Direction::Publish {
        return Ok(Route::Local);
    }
    Err(undeclared(
        leaf.map(|(settings, _)| settings),
        "topic",
        name,
    ))
}

/// Whether the service `name` of the node `node` (its full name) works, which today only those
/// inside the process do.
pub(crate) fn service(leaf: Option<&Settings>, node: &str, name: &str) -> Result<(), String> {
    let own = name
        .strip_prefix(node)
        .and_then(|rest| rest.strip_prefix('/'));
    if own.is_some_and(|own| NODE_SERVICES.contains(&own)) {
        return Ok(());
    }
    Err(undeclared(leaf, "service", name))
}

pub(crate) fn undeclared(leaf: Option<&Settings>, what: &str, name: &str) -> String {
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

    fn leaf() -> (Settings, ModuleBindings) {
        let settings = serde_json::from_value(serde_json::json!({
            "version": 1, "domain": "lab", "name": "demo/lidar", "bindings": "/b.json",
            "engine": "zenoh", "engine_config": null, "undeclared_topics": "strict",
            "topics": {"/scan": "scan", "/cmd": "cmd", "/enable": "enable"},
        }));
        let stream = serde_json::json!({"type": "a.msg.B"});
        let bindings = serde_json::from_value(serde_json::json!({
            "version": 4, "namespace": "demo/lidar", "endpoint_namespace": "demo/lidar",
            "inputs": {"cmd": {"contract": stream, "sources": []}},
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
            let leaf = leaf.map(|(settings, _)| settings);
            for name in NODE_SERVICES {
                assert_eq!(service(leaf, "/a/n", &format!("/a/n/{name}")), Ok(()));
                // Only below the name of the node itself.
                for other in [
                    format!("/a/{name}"),
                    format!("/a/nn/{name}"),
                    format!("/a/n{name}"),
                ] {
                    assert!(service(leaf, "/a/n", &other).is_err(), "{other}");
                }
            }
            assert!(service(leaf, "/a/n", "/a/n/reset").is_err());
        }
        let error = topic(None, "/scan", Direction::Publish).unwrap_err();
        assert!(error.contains("/scan") && error.contains("not started by reiny"));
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
