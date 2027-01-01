// The rclcpp node of the service tests: an ordinary ROS 2 program that knows nothing of reiny.
//
// usage: services_cpp MODE DIRECTORY NAME [--ros-args ...]
// It does and writes the same as services.py.

#include <unistd.h>

#include <chrono>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <rcl_interfaces/srv/set_parameters.hpp>
#include <rclcpp/rclcpp.hpp>
#include <std_srvs/srv/set_bool.hpp>

using namespace std::chrono_literals;
using SetBool = std_srvs::srv::SetBool;
using SetParameters = rcl_interfaces::srv::SetParameters;
using Parameters = std::vector<rcl_interfaces::msg::Parameter>;
using Results = std::vector<rcl_interfaces::msg::SetParametersResult>;
using Setting = rclcpp::Client<SetParameters>;

static std::string directory, name, who;
static const size_t BURST = 6;

static void note(const std::string & what, const std::string & text = "")
{
  std::ofstream(directory + "/" + name + "." + what, std::ios::app) << text << "\n";
}

static bool gate_is_open()
{
  return std::ifstream(directory + "/gate.open").good();
}

static SetParameters::Request::SharedPtr question(int n)
{
  auto request = std::make_shared<SetParameters::Request>();
  request->parameters.resize(2);
  auto & first = request->parameters[0];
  first.name = who;
  first.value.type = 9;
  first.value.integer_value = -n;
  first.value.double_array_value = {double(n), 0.5};
  first.value.string_array_value = {who, std::to_string(n)};
  first.value.byte_array_value = {static_cast<uint8_t>(n)};
  request->parameters[1].name = std::to_string(n);
  return request;
}

static Results results(const Parameters & parameters)
{
  Results results;
  for (const auto & parameter : parameters) {
    const auto & value = parameter.value;
    double total = 0;
    for (const double one : value.double_array_value) {
      total += one * 2;
    }
    for (const uint8_t one : value.byte_array_value) {
      total += one;
    }
    std::string strings;
    for (const auto & one : value.string_array_value) {
      strings += (strings.empty() ? "" : "/") + one;
    }
    rcl_interfaces::msg::SetParametersResult result;
    result.successful = value.integer_value < 0;
    result.reason = parameter.name + " " + strings + " " + std::to_string(int(total));
    results.push_back(result);
  }
  return results;
}

static std::string names(const Parameters & parameters)
{
  return parameters[0].name + " " + parameters[1].name;
}

static void enable(const SetBool::Request::SharedPtr request, SetBool::Response::SharedPtr response)
{
  response->success = request->data;
  response->message = name + " " + std::to_string(int(request->data));
}

static void set_parameters(
  const SetParameters::Request::SharedPtr request, SetParameters::Response::SharedPtr response)
{
  note("served", names(request->parameters));
  response->results = results(request->parameters);
}

static void check(int n, const Results & got)
{
  const bool right = got == results(question(n)->parameters);
  note("heard", (right ? "set " : "BAD set ") + std::to_string(n));
}

static void call(const Setting::SharedPtr & client, int n)
{
  client->async_send_request(
    question(n), [n](Setting::SharedFuture future) {check(n, future.get()->results);});
}

int main(int argc, char ** argv)
{
  if (argc < 4) {
    return 2;
  }
  std::string mode = argv[1];
  directory = argv[2];
  name = argv[3];
  who = name + "-" + std::to_string(getpid());
  note("pid", std::to_string(getpid()));
  rclcpp::init(argc, argv);
  auto node = std::make_shared<rclcpp::Node>(name);
  std::vector<std::shared_ptr<void>> keep;

  if (mode == "once") {
    std::ifstream file(directory + "/" + name + ".pid");
    std::string line;
    int starts = 0;
    while (std::getline(file, line)) {
      ++starts;
    }
    mode = starts == 1 ? "mute" : "serve";
  }
  if (mode == "serve" || mode == "opening") {
    keep.push_back(node->create_service<SetBool>("/enable", &enable));
    while (mode == "opening" && !gate_is_open()) {
      std::this_thread::sleep_for(20ms);
    }
    keep.push_back(node->create_service<SetParameters>("/set", &set_parameters));
  } else if (mode == "defer" || mode == "mute") {
    using Service = rclcpp::Service<SetParameters>;
    struct Open
    {
      Service::SharedPtr service;
      std::shared_ptr<rmw_request_id_t> id;
      SetParameters::Request::SharedPtr request;
    };
    keep.push_back(node->create_service<SetBool>("/enable", &enable));
    auto open = std::make_shared<std::vector<Open>>();
    keep.push_back(node->create_service<SetParameters>(
      "/set", [open](
        const Service::SharedPtr service, const std::shared_ptr<rmw_request_id_t> id,
        const SetParameters::Request::SharedPtr request) {
        note("served", names(request->parameters));
        open->push_back({service, id, request});
      }));
    if (mode == "defer") {
      auto started = std::make_shared<bool>(false);
      keep.push_back(node->create_wall_timer(20ms, [open, started]() {
        *started = *started || open->size() == 3 * BURST;
        if (*started && !open->empty()) {
          const auto middle = open->begin() + open->size() / 2;
          auto next = *middle;
          open->erase(middle);
          SetParameters::Response response;
          response.results = results(next.request->parameters);
          note("answered", names(next.request->parameters));
          next.service->send_response(*next.id, response);
        }
      }));
    }
  } else if (mode == "parameters" || mode == "idle") {
    // Its own parameter services are all it offers.
  } else {
    auto enabling = node->create_client<SetBool>("/enable");
    auto setting = node->create_client<SetParameters>("/set");
    keep.push_back(enabling);
    keep.push_back(setting);
    while (rclcpp::ok() && !enabling->wait_for_service(1s)) {
    }
    auto lost = std::make_shared<bool>(false);
    const auto watch = [&]() {
        keep.push_back(node->create_wall_timer(1s, [lost]() {
          note("lost", *lost ? "answered True" : "answered False");
        }));
      };
    const auto lose = [&]() {
        setting->async_send_request(question(1), [lost](Setting::SharedFuture) {*lost = true;});
      };
    if (mode == "early") {
      note("early", setting->service_is_ready() ? "available True" : "available False");
      lose();
      const auto end = std::chrono::steady_clock::now() + 1s;
      while (std::chrono::steady_clock::now() < end) {
        rclcpp::spin_some(node);
        std::this_thread::sleep_for(20ms);
      }
      note("early", *lost ? "answered True" : "answered False");
    }
    while (rclcpp::ok() && !setting->wait_for_service(1s)) {
    }
    if (mode == "again") {
      lose();
      while (!gate_is_open()) {
        rclcpp::spin_some(node);
        std::this_thread::sleep_for(20ms);
      }
      setting->wait_for_service();
    }
    if (mode == "early" || mode == "again") {
      call(setting, 2);
      watch();
    } else if (mode == "ask") {
      auto n = std::make_shared<int>(0);
      keep.push_back(node->create_wall_timer(20ms, [=]() {
        const int now = ++*n;
        call(setting, now);
        auto request = std::make_shared<SetBool::Request>();
        request->data = now % 2;
        enabling->async_send_request(
          request, [now](rclcpp::Client<SetBool>::SharedFuture future) {
            const auto got = future.get();
            std::istringstream words(got->message);
            std::string server;
            int data = -1;
            words >> server >> data;
            const bool right = got->success == bool(now % 2) && data == now % 2;
            note("heard", (right ? "" : "BAD ") + std::string("enable ") + std::to_string(now) +
              " " + server);
          });
      }));
    } else if (mode == "flood") {
      auto large = question(1);
      large->parameters[1].name = std::string(1 << 20, 'x');
      auto n = std::make_shared<int>(0);
      keep.push_back(node->create_wall_timer(2ms, [=]() {
        if (++*n == 50) {
          note("flooding");
        }
        try {
          setting->async_send_request(large, [](Setting::SharedFuture) {});
        } catch (const std::exception & error) {
          note("refused", error.what());
        }
      }));
    } else if (mode == "drop") {
      for (int n = 1; n <= 200; ++n) {
        auto client = node->create_client<SetParameters>("/set");
        client->async_send_request(question(n), [](Setting::SharedFuture) {});
      }
      note("sent");
    } else if (mode == "burst") {
      for (size_t n = 1; n <= BURST; ++n) {
        call(setting, int(n));
      }
    } else if (mode == "waiting") {
      auto future = setting->async_send_request(question(1));
      note("waiting");
      rclcpp::spin_until_future_complete(node, future);
      note("clean");
      rclcpp::shutdown();
      return 0;
    } else {
      return 2;
    }
  }
  rclcpp::spin(node);
  note("clean");
  rclcpp::shutdown();
  return 0;
}
