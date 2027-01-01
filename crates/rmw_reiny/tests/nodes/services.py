#!/usr/bin/env python3
"""The rclpy node of the service tests: an ordinary ROS 2 program that knows nothing of reiny.

usage: services.py MODE DIRECTORY NAME [--ros-args ...]
Servers offer /enable (SetBool) and /set (SetParameters), clients call both. Each notes what it
does in files of DIRECTORY that start with NAME.
"""

import os
import sys
import time

import rclpy
from rcl_interfaces.msg import Parameter, ParameterValue, SetParametersResult
from rcl_interfaces.srv import GetParameters, SetParameters
from rclpy.callback_groups import ReentrantCallbackGroup
from rclpy.executors import ExternalShutdownException
from rclpy.impl.implementation_singleton import rclpy_implementation
from rclpy.task import Future
from std_srvs.srv import SetBool

MODE, DIRECTORY, NAME = sys.argv[1:4]
# Another one after a restart.
WHO = f"{NAME}-{os.getpid()}"
BURST = 6
RCLError = rclpy_implementation.RCLError


def note(what, text=""):
    """Append a line to the file NAME.what."""
    with open(f"{DIRECTORY}/{NAME}.{what}", "a") as file:
        file.write(f"{text}\n")


def question(n):
    value = ParameterValue(type=9, integer_value=-n, double_array_value=[float(n), 0.5],
                           string_array_value=[WHO, str(n)], byte_array_value=[bytes([n & 0xFF])])
    return SetParameters.Request(parameters=[Parameter(name=WHO, value=value),
                                             Parameter(name=str(n))])


def results(parameters):
    def reason(parameter):
        value = parameter.value
        total = sum(value.double_array_value) * 2 + sum(byte[0] for byte in value.byte_array_value)
        return f"{parameter.name} {'/'.join(value.string_array_value)} {int(total)}"
    return [SetParametersResult(successful=p.value.integer_value < 0, reason=reason(p))
            for p in parameters]


def enable(request, response):
    response.success = request.data
    response.message = f"{NAME} {int(request.data)}"
    return response


def set_parameters(request, response):
    note("served", " ".join(p.name for p in request.parameters))
    response.results = results(request.parameters)
    return response


def serve(node):
    node.create_service(SetBool, "/enable", enable)
    node.create_service(SetParameters, "/set", set_parameters)


def defer(node, burst=3 * BURST):
    """Answer only when all requests of three clients are there, from the middle."""
    waiting = []

    async def later(request, response):
        set_parameters(request, response)
        future = Future()
        waiting.append(future)
        await future
        note("answered", " ".join(p.name for p in request.parameters))
        return response

    def answer():
        if len(waiting) == burst or later.started and waiting:
            later.started = True
            waiting.pop(len(waiting) // 2).set_result(None)

    later.started = False
    node.create_service(SetBool, "/enable", enable)
    node.create_service(SetParameters, "/set", later, callback_group=ReentrantCallbackGroup())
    node.create_timer(0.02, answer, callback_group=ReentrantCallbackGroup())


def mute(node):
    """Take requests and never answer."""
    defer(node, burst=-1)


def once(node):
    """Mute the first time it runs, and a good server after a restart."""
    with open(f"{DIRECTORY}/{NAME}.pid") as file:
        first = len(file.readlines()) == 1
    (mute if first else serve)(node)


def opening(node):
    """Offer the last service only when the gate opens."""
    node.create_service(SetBool, "/enable", enable)
    while not os.path.exists(f"{DIRECTORY}/gate.open"):
        time.sleep(0.02)
    node.create_service(SetParameters, "/set", set_parameters)


def check(n, future):
    got = future.result().results
    right = got == results(question(n).parameters)
    note("heard", f"set {n}" if right else f"BAD set {n}: {got}")


def check_enable(n, future):
    got = future.result()
    server, data = got.message.split()
    right = got.success == bool(n % 2) and int(data) == n % 2
    note("heard", f"enable {n} {server}" if right else f"BAD enable {n}: {got}")


def clients(node):
    enabling = node.create_client(SetBool, "/enable")
    setting = node.create_client(SetParameters, "/set")
    while rclpy.ok() and not (enabling.wait_for_service(1) and setting.wait_for_service(1)):
        pass
    return enabling, setting


def ask(node):
    enabling, setting = clients(node)
    state = {"n": 0}

    def tick():
        n = state["n"] = state["n"] + 1
        setting.call_async(question(n)).add_done_callback(lambda f: check(n, f))
        enabling.call_async(SetBool.Request(data=bool(n % 2))).add_done_callback(
            lambda f: check_enable(n, f))

    node.create_timer(0.02, tick)


def burst(node):
    _, setting = clients(node)
    for n in range(1, BURST + 1):
        setting.call_async(question(n)).add_done_callback(lambda f, n=n: check(n, f))


def early(node):
    """Call a service that is not there yet, and again once it is."""
    enabling = node.create_client(SetBool, "/enable")
    setting = node.create_client(SetParameters, "/set")
    while not enabling.wait_for_service(1):
        pass
    note("early", f"available {setting.service_is_ready()}")
    lost = setting.call_async(question(1))
    end = time.time() + 1
    while time.time() < end:
        rclpy.spin_once(node, timeout_sec=0.1)
    note("early", f"answered {lost.done()}")
    setting.wait_for_service()
    setting.call_async(question(2)).add_done_callback(lambda f: check(2, f))
    node.create_timer(1.0, lambda: note("lost", f"answered {lost.done()}"))


def again(node):
    """One request to a server that dies over it, and the next one to its successor."""
    _, setting = clients(node)
    lost = setting.call_async(question(1))
    while not os.path.exists(f"{DIRECTORY}/gate.open"):
        rclpy.spin_once(node, timeout_sec=0.05)
    setting.wait_for_service()
    setting.call_async(question(2)).add_done_callback(lambda f: check(2, f))
    node.create_timer(1.0, lambda: note("lost", f"answered {lost.done()}"))


def waiting(node):
    """Wait for an answer that never comes."""
    _, setting = clients(node)
    future = setting.call_async(question(1))
    note("waiting")
    rclpy.spin_until_future_complete(node, future)
    note("clean")
    sys.exit()


def flood(node):
    """Call with 1 MiB every 2 ms, whatever becomes of it."""
    _, setting = clients(node)
    large = question(1)
    large.parameters[1].name = "x" * (1 << 20)
    state = {"n": 0}

    def tick():
        state["n"] += 1
        if state["n"] == 50:
            note("flooding")
        try:
            setting.call_async(large)
        except RCLError as error:
            note("refused", error)

    node.create_timer(0.002, tick)


def drop(node):
    """Call 200 times, each with a client of its own that is destroyed at once."""
    clients(node)
    for n in range(1, 201):
        client = node.create_client(SetParameters, "/set")
        client.call_async(question(n))
        node.destroy_client(client)
    note("sent")


def orphan(node):
    """Call a service that is not there, with a client that is destroyed at once."""
    enabling = node.create_client(SetBool, "/enable")
    setting = node.create_client(SetParameters, "/set")
    while not enabling.wait_for_service(1):
        pass
    setting.call_async(question(1))
    node.destroy_client(setting)
    note("early", "sent")


def parameters(node):
    """Look at a parameter of another node, whose leaf declares that service."""
    client = node.create_client(GetParameters, "/parameters")
    client.wait_for_service()
    future = client.call_async(GetParameters.Request(names=["use_sim_time"]))
    future.add_done_callback(
        lambda f: note("heard", " ".join(f"{v.type}:{v.bool_value}" for v in f.result().values)))


def main():
    note("pid", str(os.getpid()))
    rclpy.init()
    node = rclpy.create_node(NAME)
    try:
        {"serve": serve, "defer": defer, "mute": mute, "once": once, "opening": opening,
         "ask": ask, "burst": burst, "early": early, "again": again, "waiting": waiting,
         "parameters": parameters, "flood": flood, "drop": drop,
         "orphan": orphan, "idle": lambda node: None}[MODE](node)
        rclpy.spin(node)
    except (KeyboardInterrupt, ExternalShutdownException):
        pass
    note("clean")


if __name__ == "__main__":
    main()
