use alloc::string::ToString;

use super::*;

fn parse(json: &str) -> Result<Leaf, serde_json::Error> {
    serde_json::from_str(json)
}

#[test]
fn short_and_long_ports_of_a_bin_leaf() {
    let leaf = parse(
        r#"{"version": 5,
            "impl": {"bin": "host", "companions": ["driver"],
                     "owned_children": {"driver": {"outputs": ["state"]}}},
            "in": {"ping": "ping.Ping",
                   "tick": {"type": "ctrl.Tick", "buffer": {"latest": 1}, "replay": "last"},
                   "add": {"type": "math.Add", "response": "math.Sum"}},
            "out": {"state": {"type": "owned.State", "retention": "last", "qos": "command"}}}"#,
    )
    .unwrap();
    let LeafImpl::Bin {
        bin,
        companions,
        owned_children,
    } = &leaf.implementation
    else {
        panic!("not a bin leaf");
    };
    assert_eq!(bin, "host");
    assert_eq!(companions, &["driver"]);
    assert_eq!(owned_children["driver"].outputs, ["state"]);
    assert_eq!(leaf.inputs["ping"].type_name, "ping.Ping");
    assert_eq!(leaf.inputs["ping"].kind, PortKind::Stream);
    assert_eq!(leaf.inputs["tick"].buffer, ReceiveBuffer::Latest(1));
    assert_eq!(leaf.inputs["tick"].replay, Replay::Last);
    assert_eq!(leaf.inputs["add"].kind, PortKind::Rpc);
    assert_eq!(leaf.inputs["add"].response.as_deref(), Some("math.Sum"));
    assert_eq!(leaf.outputs["state"].retention, Retention::Last);
    assert_eq!(leaf.outputs["state"].qos, QosProfile::Command);
}

#[test]
fn a_component_leaf() {
    let leaf =
        parse(r#"{"version": 5, "impl": {"component": "sender", "revision": "1"}}"#).unwrap();
    assert_eq!(
        leaf.implementation,
        LeafImpl::Component {
            component: "sender".to_string(),
            revision: "1".to_string()
        }
    );
    assert!(leaf.inputs.is_empty() && leaf.outputs.is_empty());
}

#[test]
#[allow(clippy::too_many_lines)] // one table
fn every_wrong_leaf_is_refused_by_name() {
    const BIN: &str = r#""version": 5, "impl": {"bin": "a"}"#;
    let ports = |section: &str, port: &str| format!(r#"{{{BIN}, "{section}": {{{port}}}}}"#);
    let implementation = |body: &str| format!(r#"{{"version": 5, "impl": {body}}}"#);
    let cases = [
        (
            r#"{"version": 3, "impl": {"bin": "a"}}"#.to_string(),
            "version 3",
        ),
        (r#"{"impl": {"bin": "a"}}"#.to_string(), "version"),
        (r#"{"version": 5}"#.to_string(), "impl"),
        (format!(r#"{{{BIN}, "deployment": "d"}}"#), "deployment"),
        (format!(r#"{{{BIN}, "modules": {{}}}}"#), "modules"),
        (format!(r#"{{{BIN}, "run": {{}}}}"#), "run"),
        (implementation("{}"), "exactly one of bin or component"),
        (
            implementation(r#"{"bin": "a", "component": "b", "revision": "1"}"#),
            "exactly one of bin or component",
        ),
        (
            implementation(r#"{"bin": "a", "revision": "1"}"#),
            "revision",
        ),
        (implementation(r#"{"bin": "a/b"}"#), "a/b"),
        (implementation(r#"{"component": "a"}"#), "revision"),
        (
            implementation(r#"{"component": "a", "revision": " "}"#),
            "revision",
        ),
        (
            implementation(r#"{"component": "a", "revision": "1", "companions": []}"#),
            "companions",
        ),
        (
            implementation(r#"{"component": "a", "revision": "1", "owned_children": {}}"#),
            "owned_children",
        ),
        (
            implementation(r#"{"bin": "a", "owned_children": {"d": {}, "d": {}}}"#),
            "`d` is written twice",
        ),
        // A key written without a value is not the same as a key left out.
        (
            implementation(r#"{"bin": "a", "companions": null}"#),
            "leave the key out",
        ),
        (
            implementation(r#"{"bin": "a", "owned_children": null}"#),
            "leave the key out",
        ),
        (
            implementation(r#"{"bin": "a", "component": null}"#),
            "leave the key out",
        ),
        (
            implementation(r#"{"component": "a", "revision": null}"#),
            "leave the key out",
        ),
        (
            implementation(r#"{"bin": "a", "companions": ["b/c"]}"#),
            "b/c",
        ),
        (
            implementation(r#"{"bin": "a", "companions": ["b", "b"]}"#),
            "companions names `b` again",
        ),
        (
            implementation(r#"{"bin": "a", "companions": ["a"]}"#),
            "companions names `a` again",
        ),
        (
            implementation(r#"{"bin": "a", "owned_children": {"d/e": {}}}"#),
            "d/e",
        ),
        (
            implementation(r#"{"bin": "a", "owned_children": {"d": {"inputs": ["p"]}}}"#),
            "owned_children.d delegates `p`",
        ),
        (
            r#"{"version": 5, "impl": {"bin": "a", "owned_children":
                {"d": {"outputs": ["p"]}, "e": {"outputs": ["p"]}}}, "out": {"p": "a.A"}}"#
                .to_string(),
            "owned_children.e delegates `p`",
        ),
        (
            ports("in", r#""p": "a.A", "p": "a.B""#),
            "`p` is written twice",
        ),
        (ports("in", r#""a/b": "a.A""#), "a/b"),
        (ports("in", r#""in": "a.A""#), "`in`"),
        (ports("in", r#""p": {"type": "a.A"}"#), "write `p: a.A`"),
        (ports("out", r#""p": {"response": "a.B"}"#), "type"),
        (ports("out", r#""p": """#), "p"),
        (ports("out", r#""p": 1"#), "type name"),
        (
            ports(
                "in",
                r#""p": {"type": "a.A", "kind": "rpc", "response": "a.B"}"#,
            ),
            "kind",
        ),
        (
            ports("in", r#""p": {"type": "a.A", "semantics": {}}"#),
            "semantics",
        ),
        (
            ports("in", r#""p": {"type": "a.A", "qos": "command"}"#),
            "outputs",
        ),
        (
            ports("out", r#""p": {"type": "a.A", "replay": "last"}"#),
            "inputs",
        ),
        (
            ports("in", r#""p": {"type": "a.A", "buffer": {"latest": 0}}"#),
            "positive",
        ),
        (
            ports(
                "in",
                r#""p": {"type": "a.A", "response": "a.B", "replay": "last"}"#,
            ),
            "RPC",
        ),
    ];
    for (text, expected) in cases {
        let error = parse(&text).map(|_| ()).unwrap_err().to_string();
        assert!(error.contains(expected), "{text}: {error}");
    }
}
