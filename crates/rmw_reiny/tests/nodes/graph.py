#!/usr/bin/env python3
"""Jazzy graph probes using the public rclpy node interface."""

import json
from pathlib import Path
import sys
import time

import rclpy
from rclpy.executors import ExternalShutdownException
from rclpy.impl.implementation_singleton import rclpy_implementation as _rclpy
from std_msgs.msg import String
from std_srvs.srv import SetBool


def wait_for(query, found):
    deadline = time.monotonic() + 10
    result = query()
    while not found(result) and time.monotonic() < deadline:
        time.sleep(0.02)
        result = query()
    return result


def by_node(node, name):
    # The same ROS name in two namespaces must not merge their endpoints.
    other = rclpy.create_node(name, namespace="/other")
    for owner, prefix in ((node, "alpha"), (other, "beta")):
        owner.create_publisher(String, f"/{prefix}_out", 10)
        owner.create_subscription(String, f"/{prefix}_in", lambda _: None, 10)
        owner.create_service(SetBool, f"/{prefix}_serve", lambda _, reply: reply)
        owner.create_client(SetBool, f"/{prefix}_call")
    queries = (
        node.get_publisher_names_and_types_by_node,
        node.get_subscriber_names_and_types_by_node,
        node.get_service_names_and_types_by_node,
        node.get_client_names_and_types_by_node,
    )
    return {space: [query(name, space) for query in queries] for space in ("/", "/other")}


def terminal(node, namespace):
    names = wait_for(node.get_node_names_and_namespaces, lambda found: ("peer", namespace) in found)
    assert ("peer", namespace) in names, f"terminal did not discover the joined domain: {names!r}"
    assert (node.get_name(), node.get_namespace()) not in names, names
    try:
        node.get_publisher_names_and_types_by_node(node.get_name(), node.get_namespace())
    except _rclpy.NodeNameNonExistentError:
        pass
    else:
        raise AssertionError("terminal node was found by name in its own graph")
    topic, service = f"{namespace}/peer/text", f"{namespace}/server/enable"
    for target, query in ((topic, node.get_topic_names_and_types),
                          (service, node.get_service_names_and_types)):
        visible = wait_for(query, lambda found: target in dict(found))
        assert target in dict(visible), f"terminal did not discover {target}: {visible!r}"
    accepted = []
    for kind, create in (
        ("publisher", lambda: node.create_publisher(String, topic, 10)),
        ("subscription", lambda: node.create_subscription(String, topic, lambda _: None, 10)),
        ("client", lambda: node.create_client(SetBool, service)),
        ("service", lambda: node.create_service(SetBool, service, lambda _, reply: reply)),
    ):
        try:
            create()
        except _rclpy.RCLError as error:
            print(f"{kind} refused: {error}")
        else:
            accepted.append(kind)
    assert not accepted, f"joined terminal unexpectedly opened: {', '.join(accepted)}"


def main():
    mode, *args = sys.argv[1:]
    rclpy.init()
    if mode == "terminal":
        node = rclpy.create_node("graph_terminal", start_parameter_services=False, enable_rosout=False)
        try:
            terminal(node, args[0])
        finally:
            node.destroy_node()
            rclpy.try_shutdown()
        return

    directory, name = args
    node = rclpy.create_node(name)
    if mode == "watch":
        node.create_publisher(String, "/probe", 10)
        answer = wait_for(node.get_node_names_and_namespaces,
                          lambda names: any(peer == "peer" for peer, _ in names))
    else:
        assert mode == "by_node", mode
        answer = by_node(node, name)
    path = Path(directory) / f"{name}.graph"
    staged = path.with_suffix(".pending")
    staged.write_text(json.dumps(answer) + "\n", encoding="utf-8")
    staged.replace(path)
    try:
        rclpy.spin(node)
    except (KeyboardInterrupt, ExternalShutdownException):
        pass
    finally:
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == "__main__":
    main()
