// Calls into the C++ of ROS. Its functions have a C interface and throw all the same: Fast CDR for
// a string with a NUL character, a type support for a library that it cannot load. An exception
// that reaches Rust ends the process, so it is caught here and handed on as a text.
//
// Nothing of ROS is included: the caller vouches for the signatures.

#include <cxxabi.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <typeinfo>

namespace
{
template<typename Call>
bool caught(char * what, std::size_t size, Call call) noexcept
{
  try {
    call();
    return false;
  } catch (const std::exception & error) {
    std::snprintf(what, size, "%s", error.what());
  } catch (...) {
    // Those of Fast CDR in Lyrical are no `std::exception`. The mangled name says enough.
    const auto * type = abi::__cxa_current_exception_type();
    std::snprintf(what, size, "an exception of the type %s", type ? type->name() : "unknown");
  }
  return true;
}
}  // namespace

extern "C" {
using Convert = std::int32_t (*)(const void *, const void *, void *);
using Find = const void * (*)(const void *, const char *);

// Each returns whether an exception was caught; then `what` holds its text.
bool rmw_reiny_convert(
  Convert function, const void * from, const void * support, void * to, std::int32_t * result,
  char * what, std::size_t size) noexcept
{
  return caught(what, size, [=]() {*result = function(from, support, to);});
}

bool rmw_reiny_find(
  Find function, const void * support, const char * identifier, const void ** found,
  char * what, std::size_t size) noexcept
{
  return caught(what, size, [=]() {*found = function(support, identifier);});
}
}
