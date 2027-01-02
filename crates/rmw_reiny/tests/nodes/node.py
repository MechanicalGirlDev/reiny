#!/usr/bin/env python3
"""The rclpy node of the tests: an ordinary ROS 2 program that knows nothing of reiny.

usage: node.py MODE DIRECTORY NAME [--ros-args ...]
It writes what it does into files of DIRECTORY that start with NAME.
"""

import os
import signal
import subprocess
import sys
import threading
import time

import rclpy
from rclpy.executors import ExternalShutdownException
from rclpy.qos import DurabilityPolicy, QoSProfile, ReliabilityPolicy
from sensor_msgs.msg import Image
from std_msgs.msg import String
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint

MODE, DIRECTORY, NAME = sys.argv[1:4]
LATCHED = QoSProfile(depth=1, durability=DurabilityPolicy.TRANSIENT_LOCAL)
BYTES = 256 * 8192


def note(what, text=""):
    """Append a line to the file NAME.what."""
    with open(f"{DIRECTORY}/{NAME}.{what}", "a") as file:
        file.write(f"{text}\n")


def pattern(n):
    return bytes((i * 7 + n) & 0xFF for i in range(256)) * (BYTES // 256)


def text(who, n):
    return String(data=f"{who} {n}")


def path(who, n):
    message = JointTrajectory(joint_names=[who, "j1"])
    message.header.stamp.sec = n
    message.header.stamp.nanosec = 7
    message.header.frame_id = who
    for shift in (0, 1):
        point = JointTrajectoryPoint(positions=[float(n), n + 0.5], accelerations=[-float(n)])
        point.time_from_start.sec = -n - shift
        point.time_from_start.nanosec = n
        message.points.append(point)
    return message


def image(who, n):
    message = Image(height=1, width=n, encoding="mono8", is_bigendian=1, step=BYTES)
    message.header.frame_id = who
    message.data.frombytes(pattern(n))
    return message


TYPES = {"text": (String, text), "path": (JointTrajectory, path), "image": (Image, image)}


def talk(node):
    publishers = {topic: node.create_publisher(kind, f"/{topic}", 10)
                  for topic, (kind, _) in TYPES.items()}
    state = {"n": 0}

    def tick():
        n = state["n"] = state["n"] + 1
        if n == 1:
            note("spinning")
        for topic, (_, make) in TYPES.items():
            # The image is large, and debug builds are slow.
            if topic != "image" or n % 10 == 0:
                try:
                    publishers[topic].publish(make(NAME, n))
                except Exception:
                    # After SIGINT rclpy refuses to publish, with every middleware.
                    if rclpy.ok():
                        raise

    node.create_timer(0.05, tick)


def received(topic, message):
    who, n = {
        "text": lambda: (message.data.split()[0], int(message.data.split()[1])),
        "path": lambda: (message.header.frame_id, message.header.stamp.sec),
        "image": lambda: (message.header.frame_id, message.width),
    }[topic]()
    right = message == TYPES[topic][1](who, n)
    note("heard", f"{topic} {who} {n}" if right else f"BAD {topic} {who} {n}")


def listen(node):
    for topic, (kind, _) in TYPES.items():
        node.create_subscription(kind, f"/{topic}", lambda m, t=topic: received(t, m), 10)


def flood(node):
    """Publish as fast as it goes, beside the thread that spins."""
    path_publisher = node.create_publisher(JointTrajectory, "/path", 10)
    texts = node.create_publisher(String, "/text", 10)
    images = node.create_publisher(Image, "/image", 10)
    large = image(NAME, 1)

    def run():
        n = 0
        try:
            while path_publisher and rclpy.ok():
                n += 1
                texts.publish(text(NAME, n))
                if n % 10 == 0:
                    images.publish(large)
                if n == 100:
                    note("flooding")
        except Exception:
            if rclpy.ok():
                raise

    threading.Thread(target=run).start()


def wait():
    """Stand still without spinning, as a start that takes long does."""
    note("waiting")
    try:
        time.sleep(60)
    except KeyboardInterrupt:
        note("clean")
    sys.exit()


def nul(node):
    """A string that rclcpp cannot send."""
    publisher = node.create_publisher(String, "/text", 10)
    node.create_timer(0.05, lambda: publisher.publish(String(data="cut here\0and lost")))


def unspun(node):
    talk(node)
    wait()


def stall(node):
    node.create_publisher(String, "/text", 10)
    wait()


def spin(node):
    try:
        rclpy.spin(node)
    except (KeyboardInterrupt, ExternalShutdownException):
        pass
    note("clean")


def hang(node):
    def stuck():
        note("hung")
        while True:
            time.sleep(1)
    node.create_subscription(String, "/text", lambda _: stuck(), 10)


def late(node):
    """Subscribe long after the value was published, and once more after that."""
    time.sleep(1.5)
    for turn in ("first", "second"):
        got = []
        subscription = node.create_subscription(String, "/map", got.append, LATCHED)
        end = time.time() + 10
        while not got and time.time() < end and rclpy.ok():
            rclpy.spin_once(node, timeout_sec=0.1)
        note("heard", f"{turn} {got[0].data if got else 'nothing'}")
        node.destroy_subscription(subscription)
    node.create_subscription(String, "/map", got.append, LATCHED)


def slow(node):
    node.create_publisher(String, "/text", 10)
    time.sleep(2)
    note("opening", str(time.time_ns()))
    node.create_publisher(String, "/more", 10)


def refusals(node):
    """Each of these fails with a message that the test reads."""
    def attempt(what, action):
        try:
            action()
            note("refused", f"{what}: accepted")
        except Exception as error:
            note("refused", f"{what}: {error}".replace("\n", " "))
    from std_srvs.srv import SetBool
    attempt("topic", lambda: node.create_publisher(String, "/secret", 10))
    attempt("direction", lambda: node.create_subscription(String, "/text", print, 10))
    attempt("service", lambda: node.create_service(SetBool, "/secret_service", print))
    attempt("client", lambda: node.create_client(SetBool, "/secret_service"))
    attempt("type", lambda: node.create_publisher(Image, "/text", 10))
    attempt("latched", lambda: node.create_publisher(String, "/text", LATCHED))
    child = subprocess.run(
        [sys.executable, "-c", "import rclpy; rclpy.init()"], capture_output=True, text=True)
    note("refused", f"child {child.returncode}: {child.stderr}".replace("\n", " "))
    forked = os.fork()
    if forked == 0:
        try:
            rclpy.init(context=rclpy.Context())
            os._exit(0)
        except Exception:
            os._exit(42)
    note("refused", f"fork {os.waitstatus_to_exitcode(os.waitpid(forked, 0)[1])}")
    node.create_publisher(String, "/text", 10).publish(String(data="still here"))


def open_exchange(node):
    publisher = node.create_publisher(String, "/robot1/scan", 10)
    node.create_subscription(String, "/robot1/scan", lambda msg: note("heard", msg.data), 10)
    note("open_ready")
    node.create_timer(0.05, lambda: publisher.publish(String(data=NAME)))


def scans(node, *topics):
    outputs = [(node.create_publisher(String, topic, 10), String(data=label))
               for topic, label in topics]

    def tick():
        for publisher, message in outputs:
            publisher.publish(message)

    node.create_timer(0.05, tick)


def scan_sink(node):
    node.create_subscription(String, "/scan", lambda msg: note("heard", msg.data), 10)


def open_services(node):
    from rclpy.impl.implementation_singleton import rclpy_implementation
    from std_srvs.srv import SetBool
    for name, create in (
        ("service", lambda: node.create_service(SetBool, "/unlisted", lambda _, reply: reply)),
        ("client", lambda: node.create_client(SetBool, "/unlisted")),
    ):
        try:
            create()
        except rclpy_implementation.RCLError as error:
            note("refused", f"{name}: {error}".replace("\n", " "))
        else:
            note("refused", f"{name}: accepted")


def declared_info(node):
    import json

    node.create_subscription(String, "/text", lambda _: None, 10)
    timer = None

    def inspect():
        for peer, namespace in node.get_node_names_and_namespaces():
            if peer != "unwired":
                continue
            pubs = dict(node.get_publisher_names_and_types_by_node(peer, namespace))
            if "/text" not in pubs:
                continue
            report = [sorted(endpoint.node_name for endpoint in query("/text"))
                      for query in (node.get_publishers_info_by_topic,
                                    node.get_subscriptions_info_by_topic)]
            note("graph_info", json.dumps(report))
            timer.cancel()
            return

    timer = node.create_timer(0.02, inspect)


def open_qos(node):
    from rclpy.duration import Duration
    from rclpy.impl.implementation_singleton import rclpy_implementation

    for asked in (LATCHED, QoSProfile(depth=10, deadline=Duration(seconds=1))):
        for create in (lambda: node.create_publisher(String, "/scan", asked),
                       lambda: node.create_subscription(String, "/scan", lambda _: None, asked)):
            try:
                create()
            except rclpy_implementation.RCLError:
                pass
            else:
                raise AssertionError("open endpoint accepted an unsupported QoS policy")
    node.create_publisher(String, "/scan", 10)
    node.create_subscription(String, "/scan", lambda _: None, 10)
    note("open_ready")


def bag_resume(node):
    from rosbag2_interfaces.srv import Resume

    node.create_subscription(String, "/text", lambda msg: note("heard", msg.data), 64)
    client = node.create_client(Resume, "/rosbag2_player/resume")

    def resume():
        if os.path.isfile(f"{DIRECTORY}/{NAME}.go") and client.service_is_ready():
            timer.cancel()
            client.call_async(Resume.Request()).add_done_callback(done)

    def done(future):
        future.result()
        note("resumed")

    timer = node.create_timer(0.02, resume)


def main():
    note("pid", str(os.getpid()))
    if MODE == "early":
        wait()
    while MODE == "gated" and not os.path.exists(f"{DIRECTORY}/gate.open"):
        time.sleep(0.02)
    rclpy.init()
    if MODE == "again":
        # A node that shuts ROS down and initializes it again is the same module.
        first = rclpy.create_node("first")
        publisher = first.create_publisher(String, "/text", 10)
        publisher.publish(text(NAME, 0))
        first.destroy_node()
        rclpy.shutdown()
        rclpy.init()
    node = rclpy.create_node(NAME)
    node.get_logger().info("this line goes to /rosout")
    if MODE == "pair":
        # Two nodes in one process, each with topics of its own.
        other = rclpy.create_node("other", namespace="/inner")
        other.create_subscription(String, "/map", lambda m: note("heard", m.data), LATCHED)
        executor = rclpy.executors.SingleThreadedExecutor()
        executor.add_node(other)
        talk(node)
        executor.add_node(node)
        try:
            executor.spin()
        except (KeyboardInterrupt, ExternalShutdownException):
            pass
        return
    if MODE == "latch":
        node.create_publisher(String, "/map", LATCHED).publish(String(data=f"{NAME} map"))
    else:
        {"talk": talk, "again": talk, "gated": talk, "listen": listen, "hang": hang, "late": late,
         "slow": slow, "refusals": refusals, "flood": flood, "unspun": unspun,
         "stall": stall, "nul": nul, "bag_resume": bag_resume,
         "declared_info": declared_info, "open_qos": open_qos,
         "open_exchange": open_exchange, "scan_sink": scan_sink, "open_services": open_services,
         "open_shadow": lambda node: scans(node, ("/scan", "open"), ("/lidar_scan", "declared")),
         "scan_declared": lambda node: scans(node, ("/scan", "declared")),
         "scan_open": lambda node: scans(node, ("/scan", "open")),
         "undeclared": lambda node: node.create_publisher(String, "/secret", 10),
         }[MODE](node)
    spin(node)


if __name__ == "__main__":
    main()
