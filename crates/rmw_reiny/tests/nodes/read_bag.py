"""Read a bag independently of the RMW that recorded it."""
import sys

from rclpy.serialization import deserialize_message
from rosbag2_py import ConverterOptions, SequentialReader, StorageOptions
from std_msgs.msg import String

reader = SequentialReader()
reader.open(StorageOptions(uri=sys.argv[1], storage_id=sys.argv[3]), ConverterOptions('cdr', 'cdr'))
while reader.has_next():
    name, cdr, _ = reader.read_next()
    assert name == sys.argv[2], name
    print(deserialize_message(cdr, String).data)
