"""Exchange real CDR buffers with another RMW without starting a node."""
import sys

from rclpy.serialization import deserialize_message, serialize_message
from std_msgs.msg import Empty, String
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint

messages = [
    String(data='a string: \u65e5\u672c\u8a9e'),
    JointTrajectory(joint_names=['one', 'two'], points=[
        JointTrajectoryPoint(positions=[1.25, -2.5], velocities=[0.0, 5.125]),
        JointTrajectoryPoint(positions=[3.0, 4.0]),
    ]),
    Empty(),
]

lines = sys.stdin.read().splitlines()
if lines:
    for message, line in zip(messages, lines, strict=True):
        assert deserialize_message(bytes.fromhex(line), type(message)) == message
for message in messages:
    print(serialize_message(message).hex())
