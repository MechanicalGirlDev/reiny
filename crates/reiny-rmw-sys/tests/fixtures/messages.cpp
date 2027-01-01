#include <rmw/rmw.h>
#include <rosidl_runtime_c/string_functions.h>
#include <rosidl_typesupport_cpp/message_type_support.hpp>
#include <sensor_msgs/msg/laser_scan.hpp>
#include <std_msgs/msg/string.h>

#include <cstring>
#include <memory>

using Serialize = decltype(&rmw_serialize);
using Deserialize = decltype(&rmw_deserialize);

extern "C" bool round_trip_string(
  Serialize serialize, Deserialize deserialize, rmw_serialized_message_t * bytes)
{
  const auto destroy = std_msgs__msg__String__destroy;
  std::unique_ptr<std_msgs__msg__String, decltype(destroy)> input(
    std_msgs__msg__String__create(), destroy);
  std::unique_ptr<std_msgs__msg__String, decltype(destroy)> output(
    std_msgs__msg__String__create(), destroy);
  if (!input || !output || !rosidl_runtime_c__String__assign(&input->data, "hello Jazzy")) {
    return false;
  }
  const auto type = ROSIDL_GET_MSG_TYPE_SUPPORT(std_msgs, msg, String);
  return type && serialize(input.get(), type, bytes) == RMW_RET_OK &&
    bytes->buffer_length > 4 && deserialize(bytes, type, output.get()) == RMW_RET_OK &&
    output->data.size == 11 && std::memcmp(output->data.data, "hello Jazzy", 11) == 0;
}

extern "C" bool round_trip_scan(
  Serialize serialize, Deserialize deserialize, rmw_serialized_message_t * bytes)
try {
  sensor_msgs::msg::LaserScan input;
  input.header.stamp.sec = 123;
  input.header.frame_id = "laser";
  input.angle_min = -0.5f;
  input.ranges = {1.25f, 8.0f};
  input.intensities = {2.0f, 0.25f};
  auto type = rosidl_typesupport_cpp::get_message_type_support_handle<decltype(input)>();
  sensor_msgs::msg::LaserScan output;
  return type && serialize(&input, type, bytes) == RMW_RET_OK && bytes->buffer_length > 4 &&
    deserialize(bytes, type, &output) == RMW_RET_OK && output == input;
} catch (...) {
  return false;
}
