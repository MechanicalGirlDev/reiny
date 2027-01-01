"""The real ROS 2 peer for ros2_interop.rs; run with a sourced ROS installation."""

import select
import sys
import time

import rclpy
from rclpy.utilities import get_rmw_implementation_identifier
from std_msgs.msg import String
from std_srvs.srv import SetBool


def exchange(node):
    message_received = False
    service_called = False

    def on_message(message):
        nonlocal message_received
        assert message.data == "from reiny: caf\N{LATIN SMALL LETTER E WITH ACUTE}", repr(message.data)
        if not message_received:
            print("Reiny -> ROS topic value checked")
        message_received = True

    def reply(request, response):
        nonlocal service_called
        assert request.data is True, repr(request)
        response.success = True
        response.message = "ROS received true"
        service_called = True
        print("Reiny -> ROS SetBool request checked")
        return response

    node.create_subscription(String, "/reiny_interop_out", on_message, 10)
    publisher = node.create_publisher(String, "/reiny_interop_in", 10)
    node.create_service(SetBool, "/reiny_interop_on_ros", reply)
    client = node.create_client(SetBool, "/reiny_interop_on_reiny")
    responses = []
    response_checked = False
    ask_again = 0.0
    deadline = time.monotonic() + 85
    print("ROS endpoints created")
    while time.monotonic() < deadline:
        rclpy.spin_once(node, timeout_sec=0.1)
        # Every request counts: the reply to an earlier one may be the first to arrive.
        for response in [response for response in responses if response.done()]:
            responses.remove(response)
            result = response.result()
            assert (result.success, result.message) == (True, "Reiny received false"), repr(result)
            response_checked = True
            print("ROS -> Reiny SetBool response checked")
        now = time.monotonic()
        # A reply sent before the bridge has discovered this client is lost: ask again.
        if message_received and not response_checked and now >= ask_again and client.service_is_ready():
            responses.append(client.call_async(SetBool.Request(data=False)))
            ask_again = now + 3
            print("ROS -> Reiny SetBool request sent")
        # Ends the first step on the Rust side, so only once our own request is answered.
        if response_checked:
            publisher.publish(String(data="from ROS: na\N{LATIN SMALL LETTER I WITH DIAERESIS}ve"))
        if service_called and response_checked and select.select([sys.stdin], [], [], 0)[0]:
            assert sys.stdin.readline() == "done\n", "Reiny ended without confirming the exchange"
            return
    raise TimeoutError(
        f"message_received={message_received}, requests_unanswered={len(responses)}, "
        f"response_checked={response_checked}, service_called={service_called}"
    )


def main():
    rclpy.init()
    try:
        rmw = get_rmw_implementation_identifier()
        assert rmw == "rmw_fastrtps_cpp", rmw
        print(f"ROS RMW: {rmw}")
        node = rclpy.create_node("reiny_interop_peer", enable_rosout=False)
        try:
            exchange(node)
        finally:
            node.destroy_node()
    finally:
        rclpy.shutdown()


if __name__ == "__main__":
    main()
