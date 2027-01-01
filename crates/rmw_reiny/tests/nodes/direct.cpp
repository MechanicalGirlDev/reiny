// Calls the middleware functions directly, as rcl does, and writes down what is wrong.
//
// usage: direct MODE DIRECTORY NAME
// Topics of its leaf: out /text, /map (retention: last), /limits; in /back (its own /text).

#include <link.h>
#include <sys/mman.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <fstream>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include <rcl_interfaces/msg/detail/floating_point_range__functions.h>
#include <rcl_interfaces/msg/detail/parameter_descriptor__functions.h>
#include <rcl_interfaces/msg/detail/parameter_descriptor__struct.h>
#include <rcl_interfaces/msg/detail/parameter_descriptor__type_support.h>
#include <rcutils/error_handling.h>
#include <rcutils/strdup.h>
#include <rmw/error_handling.h>
#include <rmw/get_node_info_and_types.h>
#include <rmw/get_service_names_and_types.h>
#include <rmw/get_topic_endpoint_info.h>
#include <rmw/get_topic_names_and_types.h>
#include <rmw/names_and_types.h>
#include <rmw/qos_profiles.h>
#include <rmw/qos_string_conversions.h>
#include <rmw/rmw.h>
#include <rmw/time.h>
#include <rosidl_runtime_c/string_functions.h>
#include <std_msgs/msg/string.h>
#include <std_msgs/msg/string.hpp>
#include <std_srvs/srv/set_bool.hpp>

using String = std_msgs::msg::String;

static std::string directory, name;

static void note(const std::string & what, const std::string & text)
{
  std::ofstream(directory + "/" + name + "." + what, std::ios::app) << text << "\n";
}

static void check(const std::string & what, bool right)
{
  if (!right) {
    note("wrong", what + ": " + rcutils_get_error_string().str);
  }
}

// A call that succeeds leaves no error text behind.
#define OK(call) \
  do { \
    rcutils_reset_error(); \
    const rmw_ret_t ret = call; \
    check(#call " returned " + std::to_string(ret), ret == RMW_RET_OK); \
    check(#call " left an error behind", ret != RMW_RET_OK || !rcutils_error_is_set()); \
    rcutils_reset_error(); \
  } while (0)
#define MADE(what, call) \
  rcutils_reset_error(); \
  auto what = call; \
  check(#call " failed", what != nullptr); \
  check(#call " left an error behind", !what || !rcutils_error_is_set()); \
  rcutils_reset_error()
#define GIVES(code, call) \
  do { \
    rcutils_reset_error(); \
    const rmw_ret_t ret = call; \
    check(#call " returned " + std::to_string(ret), ret == code); \
    check(#call " gave no reason", rcutils_error_is_set()); \
    rcutils_reset_error(); \
  } while (0)

static const auto * const TEXT =
  rosidl_typesupport_cpp::get_message_type_support_handle<String>();
static const auto * const TEXT_C = ROSIDL_GET_MSG_TYPE_SUPPORT(std_msgs, msg, String);

static rmw_context_t context = rmw_get_zero_initialized_context();
static rmw_init_options_t options = rmw_get_zero_initialized_init_options();
static rmw_node_t * node;
static rmw_publisher_t * text, * text_c, * map, * limits;
static rmw_subscription_t * back, * back_c;
static const auto PUBLISHER = rmw_get_default_publisher_options();
static const auto SUBSCRIPTION = rmw_get_default_subscription_options();

static void open()
{
  auto allocator = rcutils_get_default_allocator();
  OK(rmw_init_options_init(&options, allocator));
  options.enclave = rcutils_strdup("/", allocator);
  rmw_init_options_t copy = rmw_get_zero_initialized_init_options();
  OK(rmw_init_options_copy(&options, &copy));
  OK(rmw_init_options_fini(&copy));
  OK(rmw_init(&options, &context));
  MADE(made, rmw_create_node(&context, name.c_str(), "/"));
  node = made;
  const auto & qos = rmw_qos_profile_default;
  auto latched = qos;
  latched.depth = 1;
  latched.durability = RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
  const auto * descriptor = ROSIDL_GET_MSG_TYPE_SUPPORT(rcl_interfaces, msg, ParameterDescriptor);
  MADE(a, rmw_create_publisher(node, TEXT, "/text", &qos, &PUBLISHER));
  MADE(b, rmw_create_publisher(node, TEXT_C, "/text", &qos, &PUBLISHER));
  MADE(c, rmw_create_publisher(node, TEXT, "/map", &latched, &PUBLISHER));
  MADE(d, rmw_create_publisher(node, descriptor, "/limits", &qos, &PUBLISHER));
  MADE(e, rmw_create_subscription(node, TEXT, "/back", &qos, &SUBSCRIPTION));
  MADE(f, rmw_create_subscription(node, TEXT_C, "/back", &qos, &SUBSCRIPTION));
  text = a;
  text_c = b;
  map = c;
  limits = d;
  back = e;
  back_c = f;
}

static bool eventually(const std::function<bool()> & done)
{
  for (int i = 0; i < 500; ++i) {
    if (done()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return false;
}

static String say(const std::string & data)
{
  String message;
  message.data = data;
  return message;
}

// Wait for one sample on `/back`, in C++ and in C.
static void hear(const std::string & expected)
{
  String message;
  bool taken = false;
  rmw_message_info_t info = rmw_get_zero_initialized_message_info();
  check("nothing came back", eventually([&]() {
      OK(rmw_take_with_info(back, &message, &taken, &info, nullptr));
      return taken;
    }));
  check("heard " + message.data, message.data == expected);
  auto * in_c = std_msgs__msg__String__create();
  taken = false;
  eventually([&]() {
    OK(rmw_take(back_c, in_c, &taken, nullptr));
    return taken;
  });
  check("heard in C", taken && expected == in_c->data.data);
  std_msgs__msg__String__destroy(in_c);
}

static void publish_both_ways()
{
  const auto message = say("hello");
  OK(rmw_publish(text, &message, nullptr));
  hear("hello");
  auto * in_c = std_msgs__msg__String__create();
  rosidl_runtime_c__String__assign(&in_c->data, "hello in C");
  OK(rmw_publish(text_c, in_c, nullptr));
  hear("hello in C");
  std_msgs__msg__String__destroy(in_c);
}

static void errors()
{
  publish_both_ways();
  auto allocator = rcutils_get_default_allocator();
  rmw_qos_profile_t qos;
  rmw_gid_t gid;
  bool flag;
  size_t count;
  OK(rmw_publisher_get_actual_qos(text, &qos));
  OK(rmw_subscription_get_actual_qos(back, &qos));
  OK(rmw_get_gid_for_publisher(text, &gid));
  OK(rmw_compare_gids_equal(&gid, &gid, &flag));
  OK(rmw_publisher_count_matched_subscriptions(text, &count));
  OK(rmw_subscription_count_matched_publishers(back, &count));
  for (const char * topic : {"/text", "/back", "/rosout", "/unknown"}) {
    OK(rmw_count_publishers(node, topic, &count));
    OK(rmw_count_subscribers(node, topic, &count));
    OK(rmw_count_clients(node, topic, &count));
    OK(rmw_count_services(node, topic, &count));
  }
  auto names = rcutils_get_zero_initialized_string_array();
  auto more = rcutils_get_zero_initialized_string_array();
  auto enclaves = rcutils_get_zero_initialized_string_array();
  auto types = rmw_get_zero_initialized_names_and_types();
  auto infos = rmw_get_zero_initialized_topic_endpoint_info_array();
  OK(rmw_get_node_names(node, &names, &more));
  OK(rmw_get_node_names_with_enclaves(node, &names, &more, &enclaves));
  OK(rmw_get_topic_names_and_types(node, &allocator, false, &types));
  OK(rmw_get_service_names_and_types(node, &allocator, &types));
  OK(rmw_get_publisher_names_and_types_by_node(node, &allocator, "x", "/", false, &types));
  OK(rmw_get_subscriber_names_and_types_by_node(node, &allocator, "x", "/", false, &types));
  OK(rmw_get_service_names_and_types_by_node(node, &allocator, "x", "/", &types));
  OK(rmw_get_client_names_and_types_by_node(node, &allocator, "x", "/", &types));
  OK(rmw_get_publishers_info_by_topic(node, &allocator, "/text", false, &infos));
  OK(rmw_get_subscriptions_info_by_topic(node, &allocator, "/text", false, &infos));
  MADE(graph, rmw_node_get_graph_guard_condition(node));

  MADE(guard, rmw_create_guard_condition(&context));
  MADE(set, rmw_create_wait_set(&context, 0));
  OK(rmw_trigger_guard_condition(guard));
  void * data[] = {guard->data};
  rmw_guard_conditions_t guards = {1, data};
  const rmw_time_t now = {0, 0};
  OK(rmw_wait(nullptr, &guards, nullptr, nullptr, nullptr, set, &now));
  data[0] = guard->data;
  check("a timeout", rmw_wait(nullptr, &guards, nullptr, nullptr, nullptr, set, &now) ==
    RMW_RET_TIMEOUT && !rcutils_error_is_set());
  OK(rmw_destroy_wait_set(set));
  OK(rmw_destroy_guard_condition(guard));

  const auto * bool_type =
    rosidl_typesupport_cpp::get_service_type_support_handle<std_srvs::srv::SetBool>();
  const auto own = "/" + name + "/get_parameters";
  MADE(service, rmw_create_service(node, bool_type, own.c_str(), &rmw_qos_profile_default));
  rmw_service_info_t header;
  std_srvs::srv::SetBool::Request request;
  OK(rmw_take_request(service, &header, &request, &flag));
  OK(rmw_service_request_subscription_get_actual_qos(service, &qos));
  OK(rmw_service_response_publisher_get_actual_qos(service, &qos));
  OK(rmw_destroy_service(node, service));
  MADE(rosout, rmw_create_publisher(node, TEXT, "/rosout", &rmw_qos_profile_default, &PUBLISHER));
  const auto message = say("inside");
  OK(rmw_publish(rosout, &message, nullptr));
  OK(rmw_destroy_publisher(node, rosout));

  for (auto * publisher : {text, text_c, map, limits}) {
    OK(rmw_destroy_publisher(node, publisher));
  }
  for (auto * subscription : {back, back_c}) {
    OK(rmw_destroy_subscription(node, subscription));
  }
  OK(rmw_destroy_node(node));
  OK(rmw_shutdown(&context));
  OK(rmw_context_fini(&context));
  OK(rmw_init_options_fini(&options));
}

static void refused(const char * what, rmw_ret_t ret)
{
  check(std::string(what) + " was published", ret == RMW_RET_ERROR);
  note("refused", std::string(what) + ": " + rcutils_get_error_string().str);
  rcutils_reset_error();
}

// Fast CDR throws for the first; for the second the C code of the message reports a failure.
static void exceptions()
{
  const auto nul = say(std::string("a\0b", 3));
  refused("NUL", rmw_publish(text, &nul, nullptr));
  auto * descriptor = rcl_interfaces__msg__ParameterDescriptor__create();
  rcl_interfaces__msg__FloatingPointRange__Sequence__init(&descriptor->floating_point_range, 2);
  refused("bound", rmw_publish(limits, descriptor, nullptr));
  rcl_interfaces__msg__ParameterDescriptor__destroy(descriptor);
  publish_both_ways();
}

static int protect(dl_phdr_info * info, size_t, void * how)
{
  if (!strstr(info->dlpi_name, "/librcutils.so")) {
    return 0;
  }
  const auto page = static_cast<uintptr_t>(getpagesize());
  for (int i = 0; i < info->dlpi_phnum; ++i) {
    const auto & part = info->dlpi_phdr[i];
    if (part.p_type == PT_LOAD && part.p_flags & PF_W) {
      // What is read-only after the start lies before the data and stays so.
      auto from = info->dlpi_addr + part.p_vaddr;
      const auto to = from + part.p_memsz;
      for (int j = 0; j < info->dlpi_phnum; ++j) {
        if (info->dlpi_phdr[j].p_type == PT_GNU_RELRO) {
          from = info->dlpi_addr + info->dlpi_phdr[j].p_vaddr + info->dlpi_phdr[j].p_memsz;
        }
      }
      from = from / page * page;
      check("mprotect", mprotect(reinterpret_cast<void *>(from), to - from,
        *static_cast<int *>(how)) == 0);
      return 1;
    }
  }
  return 0;
}

// Threads publish and take at once: nothing may be written that they share. Here every such write
// into rcutils ends the process.
static void shared()
{
  publish_both_ways();  // binds every function
  int how = PROT_READ;
  check("found rcutils", dl_iterate_phdr(protect, &how) == 1);
  const auto message = say("protected");
  const rmw_ret_t sent = rmw_publish(text, &message, nullptr);
  String heard;
  bool taken = false;
  const bool came = eventually([&]() {
      return rmw_take(back, &heard, &taken, nullptr) != RMW_RET_OK || taken;
    });
  how = PROT_READ | PROT_WRITE;
  dl_iterate_phdr(protect, &how);
  check("publish and take", sent == RMW_RET_OK && came && heard.data == "protected");
}

static void waits()
{
  MADE(guard, rmw_create_guard_condition(&context));
  MADE(set, rmw_create_wait_set(&context, 0));
  const rmw_time_t now = {0, 0};
  OK(rmw_trigger_guard_condition(guard));
  void * data[] = {guard->data, nullptr};
  rmw_guard_conditions_t guards = {2, data};
  GIVES(RMW_RET_INVALID_ARGUMENT,
    rmw_wait(nullptr, &guards, nullptr, nullptr, nullptr, set, &now));
  void * none[] = {nullptr};
  rmw_subscriptions_t subscriptions = {1, none};
  rmw_services_t services = {1, none};
  rmw_clients_t clients = {1, none};
  rmw_events_t events = {1, none};
  GIVES(RMW_RET_INVALID_ARGUMENT,
    rmw_wait(&subscriptions, nullptr, nullptr, nullptr, nullptr, set, &now));
  GIVES(RMW_RET_INVALID_ARGUMENT,
    rmw_wait(nullptr, nullptr, &services, nullptr, nullptr, set, &now));
  GIVES(RMW_RET_INVALID_ARGUMENT,
    rmw_wait(nullptr, nullptr, nullptr, &clients, nullptr, set, &now));
  GIVES(RMW_RET_INVALID_ARGUMENT,
    rmw_wait(nullptr, nullptr, nullptr, nullptr, &events, set, &now));
  // The refused waits have not used up the trigger.
  guards.guard_condition_count = 1;
  OK(rmw_wait(nullptr, &guards, nullptr, nullptr, nullptr, set, &now));
  OK(rmw_destroy_wait_set(set));
  OK(rmw_destroy_guard_condition(guard));
}

static std::string show(const rmw_qos_profile_t & qos)
{
  const auto endless = [](const rmw_time_t & time) {
      return rmw_time_equal(time, RMW_DURATION_INFINITE) ? "-" : "finite";
    };
  return std::string(rmw_qos_history_policy_to_str(qos.history)) + " " +
         std::to_string(qos.depth) + " " +
         rmw_qos_reliability_policy_to_str(qos.reliability) + " " +
         rmw_qos_durability_policy_to_str(qos.durability) + " " +
         rmw_qos_liveliness_policy_to_str(qos.liveliness) + " " + endless(qos.deadline) +
         endless(qos.lifespan) + endless(qos.liveliness_lease_duration);
}

static void qualities()
{
  auto open = rmw_qos_profile_system_default;
  auto best = rmw_qos_profile_best_available;
  best.depth = 0;
  best.history = RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT;
  rmw_qos_profile_t actual;
  for (const auto * asked : {&open, &best}) {
    for (const char * topic : {"/rosout", "/map", "/text"}) {
      MADE(publisher, rmw_create_publisher(node, TEXT, topic, asked, &PUBLISHER));
      OK(rmw_publisher_get_actual_qos(publisher, &actual));
      note("qos", topic + (" " + show(actual)));
      OK(rmw_destroy_publisher(node, publisher));
    }
    MADE(subscription,
      rmw_create_subscription(node, TEXT, "/parameter_events", asked, &SUBSCRIPTION));
    OK(rmw_subscription_get_actual_qos(subscription, &actual));
    note("qos", "/parameter_events " + show(actual));
    OK(rmw_destroy_subscription(node, subscription));
  }
  for (const auto durability : {RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT,
      RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE, RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL})
  {
    auto all = open;
    all.durability = durability;
    all.history = RMW_QOS_POLICY_HISTORY_KEEP_ALL;
    check("keep all on a retained output",
      rmw_create_publisher(node, TEXT, "/map", &all, &PUBLISHER) == nullptr);
    note("keep-all", rcutils_get_error_string().str);
    rcutils_reset_error();
  }
}

static void counts()
{
  const auto of = [](auto function, auto handle) {
      size_t count = 99;
      OK(function(handle, &count));
      return count;
    };
  const auto on = [](auto function, const char * topic) {
      size_t count = 99;
      OK(function(node, topic, &count));
      return count;
    };
  check("matched subscriptions", of(rmw_publisher_count_matched_subscriptions, text) == 1);
  check("matched publishers", eventually([&]() {
      return of(rmw_subscription_count_matched_publishers, back) == 1;
    }));
  check("publishers of /text", on(rmw_count_publishers, "/text") == 2);
  check("subscribers of /text", on(rmw_count_subscribers, "/text") == 1);
  check("publishers of /back", on(rmw_count_publishers, "/back") == 1);
  check("subscribers of /back", on(rmw_count_subscribers, "/back") == 2);
  MADE(rosout, rmw_create_publisher(node, TEXT, "/rosout", &rmw_qos_profile_default, &PUBLISHER));
  check("local", of(rmw_publisher_count_matched_subscriptions, rosout) == 0);
  check("local", on(rmw_count_publishers, "/rosout") == 0);
  check("unknown", on(rmw_count_subscribers, "/unknown") == 0);
  OK(rmw_destroy_publisher(node, rosout));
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
  open();
  if (mode == "errors") {
    errors();
  } else if (mode == "exceptions") {
    exceptions();
  } else if (mode == "shared") {
    shared();
  } else if (mode == "waits") {
    waits();
  } else if (mode == "qualities") {
    qualities();
  } else if (mode == "counts") {
    counts();
  }
  note("done", mode);
  for (;;) {
    pause();
  }
}
