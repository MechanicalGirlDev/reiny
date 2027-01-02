// What the test programs leave out on Humble, whose ROS does not have it.

#pragma once

#include <rmw/rmw.h>

#if __has_include(<rmw/discovery_options.h>)
#define SINCE_JAZZY(...) __VA_ARGS__
#else
#define HUMBLE
// Written down instead, so that the test shows what it did not do.
#define SINCE_JAZZY(...) note("not-in-humble", #__VA_ARGS__)
#endif
