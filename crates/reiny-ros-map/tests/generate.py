"""Sample installed .msg/.srv definitions and rclpy CDR as JSON lines."""
import argparse
import importlib
import json
from pathlib import Path
import struct
import sys

from ament_index_python import get_resource, get_resources
from rclpy.serialization import deserialize_message, serialize_message
from rosidl_adapter.parser import parse_message_string, parse_service_string
from rosidl_parser.definition import AbstractNestedType, Array, BoundedSequence, NamespacedType

# Common to all three ROS distributions; exercise nested, bounded and fixed arrays.
SELECT = """
action_msgs/msg/GoalStatusArray builtin_interfaces/msg/Time
geometry_msgs/msg/Accel geometry_msgs/msg/Point32 geometry_msgs/msg/PoseArray
geometry_msgs/msg/PoseStamped geometry_msgs/msg/PoseWithCovarianceStamped
geometry_msgs/msg/TransformStamped geometry_msgs/msg/Twist geometry_msgs/msg/Wrench
nav_msgs/msg/Odometry nav_msgs/msg/Path
sensor_msgs/msg/CameraInfo sensor_msgs/msg/CompressedImage sensor_msgs/msg/Image
sensor_msgs/msg/Imu sensor_msgs/msg/JointState sensor_msgs/msg/LaserScan
sensor_msgs/msg/MultiEchoLaserScan sensor_msgs/msg/PointCloud2 sensor_msgs/msg/Range
shape_msgs/msg/SolidPrimitive std_msgs/msg/ColorRGBA std_msgs/msg/Empty std_msgs/msg/Int8
std_msgs/msg/String std_msgs/msg/UInt8MultiArray std_msgs/msg/UInt64
std_srvs/srv/SetBool_Request std_srvs/srv/SetBool_Response
unique_identifier_msgs/msg/UUID rcl_interfaces/msg/Log
""".split()


def fill(cls, classes, seed=1):
    message, values = cls(), {}
    for i, (name, kind) in enumerate(zip(message.get_fields_and_field_types(), cls.SLOT_TYPES)):
        x = seed + i + 1
        if isinstance(kind, AbstractNestedType):
            n = kind.size if isinstance(kind, Array) else 3
            if isinstance(kind, BoundedSequence):
                n = min(n, kind.maximum_size)
            pairs = [value(kind.value_type, classes, x + j) for j in range(n)]
            actual = [a for a, _ in pairs]
            expected = [b for _, b in pairs]
        else:
            actual, expected = value(kind, classes, x)
        if name != 'structure_needs_at_least_one_member':
            setattr(message, name, actual)
            values[name] = expected
    return message, values


def value(kind, classes, x):
    if isinstance(kind, NamespacedType):
        return fill(classes['/'.join((*kind.namespaces, kind.name))], classes, x)
    name = getattr(kind, 'typename', None)
    if name is None:
        val = f's{x % 10}'[:getattr(kind, 'maximum_size', 2)]
    elif name == 'boolean':
        val = x % 2 == 0
    elif name in ('float', 'double'):
        val = (x % 7 - 3) * 0.5
    elif name == 'octet':
        return bytes([x % 251]), x % 251
    elif name.startswith('u') or name == 'char':
        val = x % 251
    else:
        val = x % 127 - 64
    return val, val


def installed():
    for pkg in sorted(get_resources('rosidl_interfaces')):
        paths, prefix = get_resource('rosidl_interfaces', pkg)
        for rel in sorted(paths.splitlines()):
            path = Path(prefix, 'share', pkg, rel)
            name = path.stem
            if rel.startswith('msg/') and path.suffix == '.msg':
                cls = getattr(importlib.import_module(f'{pkg}.msg'), name)
                yield f'{pkg}/msg/{name}', cls, shape(parse_message_string(pkg, name, path.read_text()))
            elif rel.startswith('srv/') and path.suffix == '.srv':
                cls = getattr(importlib.import_module(f'{pkg}.srv'), name)
                srv = parse_service_string(pkg, name, path.read_text())
                yield f'{pkg}/srv/{name}_Request', cls.Request, shape(srv.request)
                yield f'{pkg}/srv/{name}_Response', cls.Response, shape(srv.response)
                if hasattr(cls, 'Event'):
                    yield f'{pkg}/srv/{name}_Event', cls.Event, generated_shape(cls.Event)
            elif rel.startswith('action/') and path.suffix == '.action':
                cls = getattr(importlib.import_module(f'{pkg}.action'), name)
                messages = [cls.Goal, cls.Result, cls.Feedback, cls.Impl.FeedbackMessage]
                for service in (cls.Impl.SendGoalService, cls.Impl.GetResultService):
                    messages.extend((service.Request, service.Response))
                    if hasattr(service, 'Event'):
                        messages.append(service.Event)
                for msg in messages:
                    yield f'{pkg}/action/{msg.__name__}', msg, generated_shape(msg)


def generated_kind(kind):
    if isinstance(kind, AbstractNestedType):
        bound = (str(kind.size) if isinstance(kind, Array) else
                 f'<={kind.maximum_size}' if isinstance(kind, BoundedSequence) else '')
        return f'{generated_kind(kind.value_type)}[{bound}]'
    if isinstance(kind, NamespacedType):
        return '/'.join((*kind.namespaces, kind.name))
    name = getattr(kind, 'typename', None)
    if name is None:
        return f'string<={kind.maximum_size}' if hasattr(kind, 'maximum_size') else 'string'
    return {'boolean': 'bool', 'octet': 'byte', 'float': 'float32', 'double': 'float64'}.get(name, name)


def generated_shape(cls):
    return [(name, generated_kind(kind))
            for name, kind in zip(cls.get_fields_and_field_types(), cls.SLOT_TYPES)
            if name != 'structure_needs_at_least_one_member']


def shape(spec):
    fields = []
    for field in spec.fields:
        kind = field.type
        name = kind.type
        if kind.pkg_name:
            name = f'{kind.pkg_name}/msg/{name}'
        if kind.string_upper_bound is not None:
            name += f'<={kind.string_upper_bound}'
        if kind.is_array:
            count = '' if kind.array_size is None else str(kind.array_size)
            name += '[' + ('<=' if kind.is_upper_bound else '') + count + ']'
        fields.append((field.name, name))
    return fields


def read_value(value, kind):
    if isinstance(kind, AbstractNestedType):
        return [read_value(item, kind.value_type) for item in value]
    if isinstance(kind, NamespacedType):
        return read_message(value)
    if isinstance(value, bytes):
        return value[0]
    return value


def read_message(message):
    return {name: read_value(getattr(message, name), kind)
            for name, kind in zip(message.get_fields_and_field_types(), message.SLOT_TYPES)
            if name != 'structure_needs_at_least_one_member'}


def clear_padding(raw, name, shapes):
    """Remove uninitialized CDR padding without changing any field or length."""
    assert raw[:4] == b'\x00\x01\x00\x00', raw[:4].hex()
    data = bytearray(raw[4:])
    widths = dict.fromkeys(('bool', 'byte', 'char', 'uint8', 'int8'), 1)
    widths.update(dict.fromkeys(('uint16', 'int16'), 2))
    widths.update(dict.fromkeys(('uint32', 'int32', 'float32'), 4))
    widths.update(dict.fromkeys(('uint64', 'int64', 'float64'), 8))

    def align(at, width):
        gap = -at % width
        data[at:at + gap] = b'\0' * gap
        return at + gap

    def length(at):
        at = align(at, 4)
        return struct.unpack_from('<I', data, at)[0], at + 4

    def item(at, kind):
        if '/' in kind:
            fields = shapes[kind]
            if not fields:
                return at + 1  # synthetic storage member of a ROS empty message
            for _, field_kind in fields:
                at = field(at, field_kind)
            return at
        if kind.startswith('string'):
            count, at = length(at)
            return at + count
        width = widths[kind]
        return align(at, width) + width

    def field(at, kind):
        if '[' not in kind:
            return item(at, kind)
        element, bound = kind[:-1].split('[')
        if not bound or bound.startswith('<='):
            count, at = length(at)
        else:
            count = int(bound)
        for _ in range(count):
            at = item(at, element)
        return at

    end = item(0, name)
    assert len(data) in (end, end + (-end % 4)), name
    data[end:] = b'\0' * (len(data) - end)
    return raw[:4] + data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--all', action='store_true')
    mode.add_argument('--check', action='store_true')
    args = parser.parse_args()
    definitions = list(installed())
    available = {name: fields for name, _, fields in definitions}
    classes = {name: cls for name, cls, _ in definitions}
    if args.check:
        count = 0
        for line in sys.stdin:
            name, raw, expected = json.loads(line)
            actual = read_message(deserialize_message(bytes(raw), classes[name]))
            if actual != expected:
                raise ValueError(f'{name}: {actual!r} != {expected!r}')
            count += 1
        if count != len(available):
            raise ValueError(f'checked {count} of {len(available)} types')
        print(f'rclpy verified {count} returned CDR payloads')
        return
    names = sorted(available) if args.all else sorted(SELECT)
    needed = set(names)
    pending = list(names)
    while pending:
        name = pending.pop()
        for _, kind in available[name]:
            sub = kind.split('[')[0]
            if '/' in sub and sub not in needed:
                needed.add(sub)
                pending.append(sub)
    for name in sorted(needed):
        print(json.dumps([name, available[name]], separators=(',', ':')))
    print()
    for name in names:
        message, expected = fill(classes[name], classes)
        raw = serialize_message(message)
        if not args.all:
            raw = clear_padding(raw, name, available)
        print(json.dumps([name, raw.hex(), expected], separators=(',', ':')))


if __name__ == '__main__':
    main()
