// The rclcpp node of the tests: an ordinary ROS 2 program that knows nothing of reiny.
//
// usage: node_cpp MODE DIRECTORY NAME [--ros-args ...]
// It does and writes the same as node.py.

#include <signal.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <chrono>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <thread>

#include <rclcpp/rclcpp.hpp>
#include <rclcpp/serialization.hpp>
#include <rmw/rmw.h>
#include <sensor_msgs/msg/image.hpp>
#include <std_msgs/msg/string.hpp>
#include <trajectory_msgs/msg/joint_trajectory.hpp>

#include "distribution.h"

using namespace std::chrono_literals;
using Image = sensor_msgs::msg::Image;
using String = std_msgs::msg::String;
using Path = trajectory_msgs::msg::JointTrajectory;

static std::string directory, name;
static const size_t BYTES = 256 * 8192;

static void note(const std::string & what, const std::string & text = "")
{
  std::ofstream(directory + "/" + name + "." + what, std::ios::app) << text << "\n";
}

static String text(const std::string & who, int n)
{
  String message;
  message.data = who + " " + std::to_string(n);
  return message;
}

static Path path(const std::string & who, int n)
{
  Path message;
  message.header.stamp.sec = n;
  message.header.stamp.nanosec = 7;
  message.header.frame_id = who;
  message.joint_names = {who, "j1"};
  for (int shift : {0, 1}) {
    trajectory_msgs::msg::JointTrajectoryPoint point;
    point.positions = {double(n), n + 0.5};
    point.accelerations = {-double(n)};
    point.time_from_start.sec = -n - shift;
    point.time_from_start.nanosec = n;
    message.points.push_back(point);
  }
  return message;
}

static Image image(const std::string & who, int n)
{
  Image message;
  message.header.frame_id = who;
  message.height = 1;
  message.width = n;
  message.encoding = "mono8";
  message.is_bigendian = 1;
  message.step = BYTES;
  message.data.resize(BYTES);
  for (size_t i = 0; i < BYTES; ++i) {
    message.data[i] = static_cast<uint8_t>(i * 7 + n);
  }
  return message;
}

// How SIGINT came: 1 sent to the main thread, 2 in any other way.
static volatile sig_atomic_t interrupted = 0;

static void on_interrupt(int, siginfo_t * info, void *)
{
  const bool on_main = syscall(SYS_gettid) == getpid();
  interrupted = on_main && info->si_code == SI_TKILL ? 1 : 2;
}

// Stand still without spinning, as a start that takes long does.
static void wait(bool deaf)
{
  note("waiting");
  if (deaf) {
    std::this_thread::sleep_for(60s);
  } else {
    rclcpp::sleep_for(60s);  // ends with the context
    note("clean");
  }
}

static void heard(const std::string & topic, const std::string & who, int n, bool right)
{
  note("heard", (right ? "" : "BAD ") + topic + " " + who + " " + std::to_string(n));
}

int main(int argc, char ** argv)
{
  if (argc < 4) {
    return 2;
  }
  const std::string mode = argv[1];
  directory = argv[2];
  name = argv[3];
  note("pid", std::to_string(getpid()));
  if (mode == "early") {
    wait(true);
  }
  while (mode == "gated" && !std::ifstream(directory + "/gate.open")) {
    std::this_thread::sleep_for(20ms);
  }
  if (mode == "bare") {
    rclcpp::init(argc, argv, rclcpp::InitOptions(), rclcpp::SignalHandlerOptions::None);
  } else {
    rclcpp::init(argc, argv);
  }
  auto node = std::make_shared<rclcpp::Node>(
    name, rclcpp::NodeOptions().use_intra_process_comms(mode == "open_intra"));
  RCLCPP_INFO(node->get_logger(), "this line goes to /rosout");
  const auto latched = rclcpp::QoS(1).transient_local();
  std::vector<std::shared_ptr<void>> keep;
  std::thread flood;
  const bool deaf = mode == "unspun-deaf" || mode == "stall-deaf";

  if (mode == "handler") {
    struct sigaction action = {};
    action.sa_sigaction = on_interrupt;
    action.sa_flags = SA_SIGINFO;
    sigaction(SIGINT, &action, nullptr);
    auto publisher = node->create_publisher<String>("/text", 10);
    while (!interrupted) {
      usleep(10000);
    }
    note("interrupted", interrupted == 1 ? "main thread" : "process");
    return 0;
  } else if (mode == "stall" || deaf) {
    auto publisher = node->create_publisher<String>("/text", 10);
    wait(deaf);
    return 0;
  } else if (mode == "flood") {
    keep.push_back(node->create_publisher<Path>("/path", 10));
    auto texts = node->create_publisher<String>("/text", 10);
    auto images = node->create_publisher<Image>("/image", 10);
    flood = std::thread([=]() {
      const auto large = image(name, 1);
      for (int n = 1; rclcpp::ok(); ++n) {
        texts->publish(text(name, n));
        if (n % 10 == 0) {
          images->publish(large);
        }
        if (n == 100) {
          note("flooding");
        }
      }
    });
  } else if (mode == "talk" || mode == "bare" || mode == "unspun" || mode == "gated") {
    auto texts = node->create_publisher<String>("/text", 10);
    auto paths = node->create_publisher<Path>("/path", 10);
    auto images = node->create_publisher<Image>("/image", 10);
    auto n = std::make_shared<int>(0);
    keep.push_back(node->create_wall_timer(50ms, [=]() {
      ++*n;
      texts->publish(text(name, *n));
      paths->publish(path(name, *n));
      if (*n % 10 == 0) {
        images->publish(image(name, *n));
      }
    }));
    if (mode == "unspun") {
      wait(false);
      return 0;
    }
  } else if (mode == "open_intra" || mode == "open_ignore") {
    const bool intra = mode == "open_intra";
    auto publisher = node->create_publisher<String>("/scan", 10);
    rclcpp::SubscriptionOptions options;
    options.ignore_local_publications = !intra;
    keep.push_back(node->create_subscription<String>("/scan", 10, [](const String & msg) {
      note("heard", msg.data);
    }, options));
    if (intra) {
      keep.push_back(node->create_subscription<String>("/scan", 10, [](const String & msg) {
        note("also_heard", msg.data);
      }));
    }
    auto n = std::make_shared<int>(0);
    keep.push_back(node->create_wall_timer(25ms, [publisher, n, intra]() {
      if (*n >= (intra ? 50 : 1) || !std::ifstream(directory + "/gate.open")) {
        return;
      }
      auto msg = std::make_unique<String>();
      ++*n;
      msg->data = intra ? std::to_string(*n) : "own";
      publisher->publish(std::move(msg));
    }));
  } else if (mode == "bag_talk") {
    auto pub = node->create_publisher<String>("/text", 10);
    while (rclcpp::ok() && !std::ifstream(directory + "/" + name + ".go")) {
      rclcpp::sleep_for(20ms);
    }
    for (int n = 0; rclcpp::ok() && n < 10; ++n) {
      auto message = text(name, n);
      pub->publish(message);
      rclcpp::sleep_for(50ms);
      note("sent", message.data);
    }
    rclcpp::sleep_for(60s);
  } else if (mode == "loss" || mode == "bad_take") {
    rclcpp::SubscriptionOptions options;
    if (mode == "loss") {
      options.event_callbacks.message_lost_callback = [](const auto & status) {
        note("lost", std::to_string(status.total_count));
      };
    }
    auto target = node->create_subscription<String>("/text", 1,
      [](const String & value) { note("last", value.data); }, options);
    // A separate, deeper reader observes the last sample without draining the target.
    auto fence = node->create_subscription<String>("/text", 32, [](const String &) {});
    note("armed");
    String value;
    rclcpp::MessageInfo info;
    while (rclcpp::ok()) {
      if (fence->take(value, info) && value.data == "writer 9") {
        break;
      }
      rclcpp::sleep_for(2ms);
    }
    if (mode == "bad_take" && rclcpp::ok()) {
      auto serialized = rmw_get_zero_initialized_serialized_message();
      auto allocator = rcutils_get_default_allocator();
      allocator.reallocate = [](void *, size_t, void *) -> void * { return nullptr; };
      if (rmw_serialized_message_init(&serialized, 1, &allocator) != RMW_RET_OK) {
        throw std::runtime_error("cannot initialize the allocator probe");
      }
      bool taken = true;
      auto handle = target->get_subscription_handle();
      auto code = rmw_take_serialized_message(rcl_subscription_get_rmw_handle(handle.get()),
        &serialized, &taken, nullptr);
      note("take", std::string(code == RMW_RET_BAD_ALLOC ? "bad_alloc" : "wrong return code") +
        (taken ? " taken" : " not taken"));
      rmw_reset_error();
      if (rmw_serialized_message_fini(&serialized) != RMW_RET_OK) {
        throw std::runtime_error("cannot free the allocator probe");
      }
    }
    keep.push_back(target);
  } else if (mode == "generic_talk") {
    auto pub = node->create_generic_publisher("/text", "std_msgs/msg/String", 64);
    rclcpp::Serialization<String> codec;
    for (int n = 0; rclcpp::ok(); ++n) {
      auto message = text(name, n);
      rclcpp::SerializedMessage cdr;
      codec.serialize_message(&message, &cdr);
      pub->publish(cdr);
      note("sent", message.data);
      rclcpp::sleep_for(50ms);
    }
  } else if (mode == "generic_listen" || mode == "nested_listen" || mode == "latched_listen") {
    const auto topic = mode == "nested_listen" ? "/robot/text" : "/text";
    auto qos = rclcpp::QoS(64);
    if (mode == "latched_listen") {
      qos.transient_local();
    }
    const auto decoded = [](const rclcpp::SerializedMessage & cdr) {
        rclcpp::Serialization<String> codec;
        String value;
        codec.deserialize_message(&cdr, &value);
        return value.data;
      };
#ifdef HUMBLE  // its generic subscriptions do not hand over the message info
    const auto heard = [=](std::shared_ptr<rclcpp::SerializedMessage> cdr) {
        note("heard", decoded(*cdr));
      };
#else
    const auto heard = [=](std::shared_ptr<rclcpp::SerializedMessage> cdr, const rclcpp::MessageInfo & info) {
        const auto & meta = info.get_rmw_message_info();
        note("heard", (meta.received_timestamp > 0 && meta.publisher_gid.implementation_identifier ?
          "" : "BAD ") + decoded(*cdr));
      };
#endif
    auto sub = node->create_generic_subscription(topic, "std_msgs/msg/String", qos, heard);
    rclcpp::spin(node);
  } else if (mode == "open_exchange") {
    const auto topic = "/robot1/scan";
    auto publisher = node->create_publisher<String>(topic, 10);
    keep.push_back(node->create_subscription<String>(topic, 10, [](const String & message) {
      note("heard", message.data);
    }));
    keep.push_back(node->create_wall_timer(50ms, [publisher]() {
      String message;
      message.data = name;
      publisher->publish(message);
    }));
  } else if (mode == "listen") {
    keep.push_back(node->create_subscription<String>("/text", 10, [](const String & message) {
      std::istringstream words(message.data);
      std::string who;
      int n = 0;
      words >> who >> n;
      heard("text", who, n, message == text(who, n));
    }));
    keep.push_back(node->create_subscription<Path>("/path", 10, [](const Path & message) {
      const int n = message.header.stamp.sec;
      const auto & who = message.header.frame_id;
      heard("path", who, n, message == path(who, n));
    }));
    keep.push_back(node->create_subscription<Image>("/image", 10, [](const Image & message) {
      const int n = message.width;
      const auto & who = message.header.frame_id;
      heard("image", who, n, message == image(who, n));
    }));
  } else if (mode == "lazy") {
    auto texts = node->create_publisher<String>("/text", 10);
    String nul;
    nul.data = std::string("a\0b", 3);
    try {
      texts->publish(nul);
      note("refused", "accepted");
    } catch (const std::exception & error) {
      note("refused", error.what());
    }
    auto n = std::make_shared<int>(0);
    keep.push_back(node->create_wall_timer(50ms, [=]() {
      if (texts->get_subscription_count() > 0 && node->count_subscribers("/text") > 0) {
        texts->publish(text(name, ++*n));
      }
    }));
  } else if (mode == "watch") {
    auto subscription = node->create_subscription<String>("/text", 10, [](const String & message) {
      note("heard", "text " + message.data);
    });
    keep.push_back(subscription);
    auto last = std::make_shared<std::string>();
    keep.push_back(node->create_wall_timer(5ms, [=]() {
      const auto count = std::to_string(subscription->get_publisher_count()) + " " +
        std::to_string(node->count_publishers("/text"));
      if (count != *last) {
        *last = count;
        note("publishers", count);
      }
    }));
  } else if (mode == "intra") {
    node = std::make_shared<rclcpp::Node>(
      "inner", rclcpp::NodeOptions().use_intra_process_comms(true));
    auto one = node->create_publisher<String>("/text", 10);
    auto two = node->create_publisher<String>("/text", 10);
    try {
      node->create_subscription<String>("/text", 10, [](const String &) {});
    } catch (const std::exception & error) {
      note("refused", error.what());
    }
    keep.push_back(node->create_subscription<String>("/back", 10, [](const String & message) {
      note("heard", "back " + message.data);
    }));
    auto n = std::make_shared<int>(0);
    keep.push_back(node->create_wall_timer(50ms, [=]() {
      ++*n;
      one->publish(std::make_unique<String>(text("one", *n)));
      two->publish(std::make_unique<String>(text("two", *n)));
    }));
  } else if (mode == "grow") {
    std::vector<std::shared_ptr<rclcpp::Subscription<String>>> subscriptions;
    for (int i = 0; i < 4; ++i) {
      subscriptions.push_back(
        node->create_subscription<String>("/text", 10, [](const String &) {}));
    }
    auto guard = std::make_shared<rclcpp::GuardCondition>();
    rclcpp::WaitSet set({}, {guard});
    for (auto & subscription : subscriptions) {
      set.add_subscription(subscription);
    }
    try {
      const auto result = set.wait(20s);
      note("waited", result.kind() == rclcpp::WaitResultKind::Ready ? "ready" : "not ready");
    } catch (const std::exception & error) {
      note("waited", error.what());
    }
  } else if (mode == "latch") {
    auto publisher = node->create_publisher<String>("/map", latched);
    String message;
    message.data = name + " map";
    publisher->publish(message);
    keep.push_back(publisher);
  } else if (mode == "late") {
    std::this_thread::sleep_for(1500ms);
    for (const char * turn : {"first", "second", ""}) {
      auto got = std::make_shared<std::string>("nothing");
      auto subscription = node->create_subscription<String>(
        "/map", latched, [got](const String & message) {*got = message.data;});
      if (!*turn) {
        keep.push_back(subscription);
        break;
      }
      const auto end = std::chrono::steady_clock::now() + 10s;
      while (*got == "nothing" && std::chrono::steady_clock::now() < end && rclcpp::ok()) {
        rclcpp::spin_some(node);
        std::this_thread::sleep_for(20ms);
      }
      note("heard", std::string(turn) + " " + *got);
    }
  } else if (mode == "undeclared") {
    keep.push_back(node->create_publisher<String>("/secret", 10));
  } else if (mode == "hang") {
    keep.push_back(node->create_subscription<String>("/text", 10, [](const String &) {
      note("hung");
      for (;;) {
        std::this_thread::sleep_for(1s);
      }
    }));
  } else if (mode == "farewell") {
    // What a pre-shutdown callback publishes still goes out; nothing after it does.
    auto publisher = node->create_publisher<String>("/text", 10);
    node->get_node_base_interface()->get_context()->add_pre_shutdown_callback([publisher]() {
      publisher->publish(text("farewell", 1));
    });
    keep.push_back(publisher);
  } else {
    return 2;
  }
  rclcpp::spin(node);
  if (flood.joinable()) {
    flood.join();
  }
  note("clean");
  rclcpp::shutdown();
  if (mode == "farewell") {
    // A process that ends at once can take its last message with it.
    std::this_thread::sleep_for(200ms);
  }
  return 0;
}
