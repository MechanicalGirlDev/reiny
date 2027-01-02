// Calls the middleware functions directly, as rcl does, and writes down what is wrong.
//
// usage: direct MODE DIRECTORY NAME
// For the mode `services`: out /serve and /text, in /ask (its own /serve). Otherwise topics of its leaf: out /text, /map (retention: last), /limits; in /back (its own /text).

#include <link.h>
#include <sys/mman.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <fstream>
#include <functional>
#include <random>
#include <set>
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
#include <rmw/event.h>
#include <rmw/get_node_info_and_types.h>
#if __has_include(<rmw/get_service_endpoint_info.h>)
#define LYRICAL
#include <rmw/get_service_endpoint_info.h>
#endif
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
#include <rcl_interfaces/srv/get_parameters.hpp>
#include <std_srvs/srv/set_bool.hpp>

#include "distribution.h"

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
}

static void open_topics()
{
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
    SINCE_JAZZY(OK(rmw_count_clients(node, topic, &count)));
    SINCE_JAZZY(OK(rmw_count_services(node, topic, &count)));
  }
  auto names = rcutils_get_zero_initialized_string_array();
  auto more = rcutils_get_zero_initialized_string_array();
  auto enclaves = rcutils_get_zero_initialized_string_array();
  auto types = rmw_get_zero_initialized_names_and_types();
  auto infos = rmw_get_zero_initialized_topic_endpoint_info_array();
  OK(rmw_get_node_names(node, &names, &more));
  check("own ROS node in graph", names.size == 1 && name == names.data[0] &&
    more.size == 1 && std::string(more.data[0]) == "/");
  OK(rcutils_string_array_fini(&names));
  OK(rcutils_string_array_fini(&more));
  OK(rmw_get_node_names_with_enclaves(node, &names, &more, &enclaves));
  check("graph enclave", enclaves.size == 1 && std::string(enclaves.data[0]) == "/");
  OK(rcutils_string_array_fini(&names));
  OK(rcutils_string_array_fini(&more));
  OK(rcutils_string_array_fini(&enclaves));
  OK(rmw_get_topic_names_and_types(node, &allocator, false, &types));
  check("only declared topics in graph", types.names.size == 4);
  OK(rmw_names_and_types_fini(&types));
  OK(rmw_get_service_names_and_types(node, &allocator, &types));
  check("no undeclared services in graph", types.names.size == 0);
  OK(rmw_get_publisher_names_and_types_by_node(node, &allocator, name.c_str(), "/", false, &types));
  check("publishers by node", types.names.size == 3);
  OK(rmw_names_and_types_fini(&types));
  OK(rmw_get_subscriber_names_and_types_by_node(node, &allocator, name.c_str(), "/", false, &types));
  check("subscribers by node", types.names.size == 1 && std::string(types.names.data[0]) == "/back");
  OK(rmw_names_and_types_fini(&types));
  OK(rmw_get_service_names_and_types_by_node(node, &allocator, name.c_str(), "/", &types));
  OK(rmw_get_client_names_and_types_by_node(node, &allocator, name.c_str(), "/", &types));
  GIVES(RMW_RET_NODE_NAME_NON_EXISTENT,
    rmw_get_client_names_and_types_by_node(node, &allocator, "missing", "/", &types));
  OK(rmw_get_publishers_info_by_topic(node, &allocator, "/text", false, &infos));
  check("publisher info per ROS handle", infos.size == 2 &&
    std::string(infos.info_array[0].topic_type) == "std_msgs/msg/String" &&
    infos.info_array[0].endpoint_type == RMW_ENDPOINT_PUBLISHER);
  OK(rmw_topic_endpoint_info_array_fini(&infos, &allocator));
  OK(rmw_get_subscriptions_info_by_topic(node, &allocator, "/back", false, &infos));
  check("subscriber info per ROS handle", infos.size == 2 &&
    infos.info_array[0].endpoint_type == RMW_ENDPOINT_SUBSCRIPTION);
  OK(rmw_topic_endpoint_info_array_fini(&infos, &allocator));
  MADE(graph, rmw_node_get_graph_guard_condition(node));
#ifdef LYRICAL
  auto ends = rmw_get_zero_initialized_service_endpoint_info_array();
  GIVES(RMW_RET_UNSUPPORTED,
    rmw_get_clients_info_by_service(node, &allocator, "/serve", false, &ends));
  GIVES(RMW_RET_UNSUPPORTED,
    rmw_get_servers_info_by_service(node, &allocator, "/serve", false, &ends));
#endif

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
  auto graph_wait = [&]() {
    data[0] = graph->data;
    return rmw_wait(nullptr, &guards, nullptr, nullptr, nullptr, set, &now);
  };
  check("graph guard signals endpoint creation", graph_wait() == RMW_RET_OK);
  check("graph guard consumes a notification", graph_wait() == RMW_RET_TIMEOUT);
  MADE(extra, rmw_create_publisher(node, TEXT, "/text", &rmw_qos_profile_default, &PUBLISHER));
  check("graph guard signals a new publisher", graph_wait() == RMW_RET_OK);
  OK(rmw_destroy_publisher(node, extra));
  check("graph guard signals publisher removal", graph_wait() == RMW_RET_OK);
  check("graph guard is quiet without changes", graph_wait() == RMW_RET_TIMEOUT);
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
#ifdef HUMBLE  // its Fast CDR does not throw: the string ends at the NUL
  OK(rmw_publish(text, &nul, nullptr));
  hear("a");
#else
  refused("NUL", rmw_publish(text, &nul, nullptr));
#endif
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
  std::vector<rmw_qos_profile_t> profiles = {open};
  SINCE_JAZZY(profiles.push_back(rmw_qos_profile_best_available));
  profiles.back().depth = 0;
  profiles.back().history = RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT;
  rmw_qos_profile_t actual;
  for (const auto & profile : profiles) {
    const auto * asked = &profile;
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
  std::vector<rmw_qos_durability_policy_t> retained = {
    RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT, RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL};
  SINCE_JAZZY(retained.push_back(RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE));
  for (const auto durability : retained) {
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

static void add(const void * sum, size_t count)
{
  *static_cast<std::atomic<size_t> *>(const_cast<void *>(sum)) += count;
}

static void callbacks()
{
  auto shallow = rmw_qos_profile_default;
  shallow.depth = 1;
  MADE(reader, rmw_create_subscription(node, TEXT, "/back", &shallow, &SUBSCRIPTION));
  rmw_event_t lost = rmw_get_zero_initialized_event();
  OK(rmw_subscription_event_init(&lost, reader, RMW_EVENT_MESSAGE_LOST));
  std::atomic<size_t> fresh{0}, losses{0}, later{0};
  OK(rmw_subscription_set_on_new_message_callback(reader, add, &fresh));
  OK(rmw_event_set_callback(&lost, add, &losses));
  const auto message = say("told");
  for (int i = 0; i < 3; ++i) {
    OK(rmw_publish(text, &message, nullptr));
  }
  check("told of each message", eventually([&]() {return fresh == 3;}));
  check("told of each loss", losses == 2);
  OK(rmw_subscription_set_on_new_message_callback(reader, nullptr, nullptr));
  OK(rmw_publish(text, &message, nullptr));
  check("told of the loss only", eventually([&]() {return losses == 3;}) && fresh == 3);
  OK(rmw_subscription_set_on_new_message_callback(reader, add, &later));
  check("told of what is there", later == 1);
  OK(rmw_event_fini(&lost));
  OK(rmw_destroy_subscription(node, reader));
  // That one is gone, and another that goes on shows when a message has come.
  OK(rmw_subscription_set_on_new_message_callback(back, add, &fresh));
  const size_t before = fresh;
  OK(rmw_publish(text, &message, nullptr));
  check("the other is told", eventually([&]() {return fresh > before;}));
  check("not told after the end", later == 1 && losses == 3);
}

using SetBool = std_srvs::srv::SetBool;
static const auto * const SWITCH =
  rosidl_typesupport_cpp::get_service_type_support_handle<SetBool>();

static void say_why(const std::string & what)
{
  note("said", what + ": " + rcutils_get_error_string().str);
  rcutils_reset_error();
}

// Wait on a wait set as rcl does, until the service or the client has something.
static bool comes(rmw_wait_set_t * set, rmw_service_t * service, rmw_client_t * client)
{
  void * of_service[] = {service ? service->data : nullptr};
  void * of_client[] = {client ? client->data : nullptr};
  rmw_services_t services = {service ? 1u : 0u, of_service};
  rmw_clients_t clients = {client ? 1u : 0u, of_client};
  const rmw_time_t patience = {2, 0};
  return rmw_wait(nullptr, nullptr, &services, &clients, nullptr, set, &patience) == RMW_RET_OK;
}

static void services()
{
  const auto qos = rmw_qos_profile_services_default;
  MADE(topic, rmw_create_publisher(node, TEXT, "/text", &qos, &PUBLISHER));
  MADE(set, rmw_create_wait_set(&context, 0));
  const auto * get = rosidl_typesupport_cpp::get_service_type_support_handle<
    rcl_interfaces::srv::GetParameters>();
  check("the type of the leaf", !rmw_create_client(node, get, "/ask", &qos));
  say_why("not the type of the leaf");
  MADE(client, rmw_create_client(node, SWITCH, "/ask", &qos));
  MADE(other, rmw_create_client(node, SWITCH, "/ask", &qos));
  MADE(service, rmw_create_service(node, SWITCH, "/serve", &qos));

  check("a second server", !rmw_create_service(node, SWITCH, "/serve", &qos));
  say_why("second server");
  check("another type", !rmw_create_client(node, get, "/ask", &qos));
  say_why("other type");
  check("a topic", !rmw_create_publisher(node, TEXT, "/serve", &qos, &PUBLISHER));
  say_why("as a topic");
  check("a service", !rmw_create_service(node, SWITCH, "/text", &qos));
  say_why("topic as a service");
  check("a call", !rmw_create_client(node, SWITCH, "/serve", &qos));
  say_why("call what it offers");
  check("an offer", !rmw_create_service(node, SWITCH, "/ask", &qos));
  say_why("offer what it calls");

  bool flag = false;
  check("available", eventually([&]() {
      OK(rmw_service_server_is_available(node, client, &flag));
      return flag;
    }));
  size_t count = 99;
  for (const auto & [name, clients, servers] :
    {std::make_tuple("/ask", 2u, 1u), std::make_tuple("/serve", 1u, 1u),
      std::make_tuple("/text", 0u, 0u)})
  {
    SINCE_JAZZY(OK(rmw_count_clients(node, name, &count)));
    SINCE_JAZZY(
      check(std::string("clients of ") + name + " " + std::to_string(count), count == clients));
    SINCE_JAZZY(OK(rmw_count_services(node, name, &count)));
    SINCE_JAZZY(
      check(std::string("servers of ") + name + " " + std::to_string(count), count == servers));
  }
  OK(rmw_count_publishers(node, "/serve", &count));
  check("a service is no topic", count == 0);
  auto graph_allocator = rcutils_get_default_allocator();
  auto graph_types = rmw_get_zero_initialized_names_and_types();
  OK(rmw_get_service_names_and_types_by_node(node, &graph_allocator, name.c_str(), "/", &graph_types));
  check("declared server by node", graph_types.names.size == 1 &&
    std::string(graph_types.names.data[0]) == "/serve" && graph_types.types[0].size == 1 &&
    std::string(graph_types.types[0].data[0]) == "std_srvs/srv/SetBool");
  OK(rmw_names_and_types_fini(&graph_types));
  OK(rmw_get_client_names_and_types_by_node(node, &graph_allocator, name.c_str(), "/", &graph_types));
  check("declared clients by node", graph_types.names.size == 1 &&
    std::string(graph_types.names.data[0]) == "/ask" && graph_types.types[0].size == 1 &&
    std::string(graph_types.types[0].data[0]) == "std_srvs/srv/SetBool");
  OK(rmw_names_and_types_fini(&graph_types));
  SINCE_JAZZY(rmw_gid_t one, two);
  SINCE_JAZZY(OK(rmw_get_gid_for_client(client, &one)));
  SINCE_JAZZY(OK(rmw_get_gid_for_client(other, &two)));
  SINCE_JAZZY(OK(rmw_compare_gids_equal(&one, &two, &flag)));
  SINCE_JAZZY(check("two clients have two gids", !flag));
  rmw_qos_profile_t actual;
  OK(rmw_client_request_publisher_get_actual_qos(client, &actual));
  OK(rmw_client_response_subscription_get_actual_qos(client, &actual));
  OK(rmw_service_request_subscription_get_actual_qos(service, &actual));
  OK(rmw_service_response_publisher_get_actual_qos(service, &actual));
  check("depth", actual.depth == 256 && actual.history == RMW_QOS_POLICY_HISTORY_KEEP_LAST);

  // Two clients at once, answered in the other order.
  SetBool::Request request;
  SetBool::Response response;
  rmw_service_info_t info, second;
  int64_t number = 0, others = 0;
  const auto take = [&](rmw_service_info_t & into) {
      bool taken = false;
      check("a request comes", comes(set, service, nullptr));
      OK(rmw_take_request(service, &into, &request, &taken));
      check("a request is taken", taken);
    };
  const auto hear = [&](rmw_client_t * from, int64_t expected, const std::string & text) {
      bool taken = false;
      rmw_service_info_t header;
      check("an answer comes", comes(set, nullptr, from));
      OK(rmw_take_response(from, &header, &response, &taken));
      check("answer " + response.message, taken && response.message == text);
      check("number", header.request_id.sequence_number == expected);
      check("time", header.source_timestamp == 0 && header.received_timestamp > 0);
    };
  request.data = true;
  OK(rmw_send_request(client, &request, &number));
  take(info);
  check("the first request", request.data);
  request.data = false;
  OK(rmw_send_request(other, &request, &others));
  take(second);
  check("the second request", !request.data);
  response.message = "to the other";
  OK(rmw_send_response(service, &second.request_id, &response));
  response.message = "to the first";
  OK(rmw_send_response(service, &info.request_id, &response));
  hear(client, number, "to the first");
  hear(other, others, "to the other");

  // Without a wait: a registered function is told of the request and of the answer.
  std::atomic<size_t> asked{0}, answered{0};
  OK(rmw_service_set_on_new_request_callback(service, add, &asked));
  OK(rmw_client_set_on_new_response_callback(client, add, &answered));
  OK(rmw_send_request(client, &request, &number));
  check("told of the request", eventually([&]() {return asked == 1;}));
  take(info);
  response.message = "told";
  OK(rmw_send_response(service, &info.request_id, &response));
  check("told of the answer", eventually([&]() {return answered == 1;}));
  hear(client, number, "told");
  OK(rmw_service_set_on_new_request_callback(service, nullptr, nullptr));
  OK(rmw_client_set_on_new_response_callback(client, nullptr, nullptr));

  // Answers that nobody waits for.
  check("twice", rmw_send_response(service, &info.request_id, &response) == RMW_RET_TIMEOUT);
  say_why("answered twice");
  info.request_id.sequence_number = INT64_MAX;
  check("never", rmw_send_response(service, &info.request_id, &response) == RMW_RET_ERROR);
  say_why("never asked");

  // An answer that cannot be sent is an error here, and no answer there.
  OK(rmw_send_request(client, &request, &number));
  take(info);
  response.message = std::string("a\0b", 3);
#ifdef HUMBLE  // as in `exceptions`
  OK(rmw_send_response(service, &info.request_id, &response));
  hear(client, number, "a");
#else
  check("NUL", rmw_send_response(service, &info.request_id, &response) == RMW_RET_ERROR);
  say_why("NUL in an answer");
#endif

  // The client goes with its request open. The late answer harms nobody.
  std::atomic<size_t> gone{0};
  OK(rmw_send_request(other, &request, &others));
  take(info);
  OK(rmw_client_set_on_new_response_callback(other, add, &gone));
  OK(rmw_destroy_client(node, other));
  response.message = "late";
  OK(rmw_send_response(service, &info.request_id, &response));
  bool taken = true;
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  OK(rmw_take_response(client, &info, &response, &taken));
  check("nobody gets what was for another", !taken);
  check("a client that is gone is not told", gone == 0);

  // On and off in the order of the calls: the last one decides what a motor does.
  std::mt19937 random(7);
  std::vector<bool> sent, arrived;
  for (int i = 0; i < 200; ++i) {
    request.data = random() % 2;
    sent.push_back(request.data);
    OK(rmw_send_request(client, &request, &number));
  }
  while (arrived.size() < sent.size() && comes(set, service, nullptr)) {
    OK(rmw_take_request(service, &info, &request, &taken));
    if (taken) {
      arrived.push_back(request.data);
      OK(rmw_send_response(service, &info.request_id, &response));
    }
  }
  check("requests in another order", sent == arrived);
  for (size_t i = 0; i < sent.size() && comes(set, nullptr, client); ++i) {
    OK(rmw_take_response(client, &info, &response, &taken));
  }

  // Nobody takes them: reiny holds 256, one is ready, one is on its way, and the rest is refused.
  // 256 may wait to be sent, so give them time.
  for (int i = 0; i < 400; ++i) {
    OK(rmw_send_request(client, &request, &number));
    std::this_thread::sleep_for(std::chrono::milliseconds(i % 100 ? 0 : 200));
  }
  // All have arrived before the first is taken, which makes room for another.
  std::this_thread::sleep_for(std::chrono::seconds(1));
  std::set<int64_t> numbers;
  while (comes(set, service, nullptr)) {
    OK(rmw_take_request(service, &info, &request, &taken));
    if (taken) {
      check("a request came twice", numbers.insert(info.request_id.sequence_number).second);
    }
  }
  note("said", "bounded: " + std::to_string(numbers.size()) + " of 400 requests");
  check("the bound", numbers.size() > 200 && numbers.size() <= 258);

  // Without its service the port refuses, and a new service does not get old requests.
  OK(rmw_destroy_service(node, service));
  SINCE_JAZZY(OK(rmw_count_services(node, "/serve", &count)));
  SINCE_JAZZY(check("no server", count == 0));
  OK(rmw_send_request(client, &request, &number));
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  MADE(next, rmw_create_service(node, SWITCH, "/serve", &qos));
  service = next;
  check("an old request", !comes(set, service, nullptr));
  OK(rmw_send_request(client, &request, &number));
  take(info);
  response.message = "anew";
  OK(rmw_send_response(service, &info.request_id, &response));
  hear(client, number, "anew");

  // What waits for a service that goes is not for the next one, and an answer to one of its
  // requests is none to a request of the next one.
  request.data = false;
  OK(rmw_send_request(client, &request, &number));
  take(info);
  for (int i = 0; i < 50; ++i) {
    OK(rmw_send_request(client, &request, &number));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  OK(rmw_destroy_service(node, service));
  MADE(last, rmw_create_service(node, SWITCH, "/serve", &qos));
  service = last;
  check("a request to the one before", !comes(set, service, nullptr));
  while (comes(set, service, nullptr)) {
    OK(rmw_take_request(service, &second, &request, &taken));
  }
  request.data = true;
  OK(rmw_send_request(client, &request, &number));
  take(second);
  check("the new request", request.data);
  response.message = "to the old one";
  check("an old answer",
    rmw_send_response(service, &info.request_id, &response) == RMW_RET_TIMEOUT);
  say_why("old answer");
  response.message = "to the new one";
  OK(rmw_send_response(service, &second.request_id, &response));
  hear(client, number, "to the new one");

  OK(rmw_destroy_service(node, service));
  OK(rmw_destroy_client(node, client));
  OK(rmw_destroy_wait_set(set));
  OK(rmw_destroy_publisher(node, topic));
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
  if (mode == "services") {
    services();
    note("done", mode);
    for (;;) {
      pause();
    }
  }
  open_topics();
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
  } else if (mode == "callbacks") {
    callbacks();
  }
  note("done", mode);
  for (;;) {
    pause();
  }
}
