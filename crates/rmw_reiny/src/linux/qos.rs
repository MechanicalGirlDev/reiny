//! What of a node's quality of service the contract of its port can carry.
//!
//! The leaf says what happens on the bus. A request that it cannot live up to is refused when the
//! endpoint is created, with the reason. Reliable never becomes a send that blocks: that would
//! delay a stop.

use std::ffi::c_char;

use reiny::bindings::{EndpointContract, QosProfile, Replay, Retention};

use super::ffi::{present, put};
use super::names::Direction;
use super::sys::{self, rmw_qos_profile_t as Qos, rmw_ret_t, rmw_time_t};

/// The queue of a subscription that keeps all or leaves it open: that of every reiny input.
pub(crate) const KEEP_ALL: usize = 256;

pub(crate) fn copy(qos: &Qos) -> Qos {
    Qos {
        deadline: time(&qos.deadline),
        lifespan: time(&qos.lifespan),
        liveliness_lease_duration: time(&qos.liveliness_lease_duration),
        ..*qos
    }
}

/// What was left open is for ever.
fn time(time: &rmw_time_t) -> rmw_time_t {
    if is_finite(time) {
        return rmw_time_t { ..*time };
    }
    rmw_time_t {
        sec: 9_223_372_036,
        nsec: 854_775_807,
    }
}

/// The quality of service of an endpoint that stays inside the process: what the node asked for,
/// and the values of an open port for what it left open.
pub(crate) fn inside(asked: &Qos) -> Qos {
    let mut qos = copy(asked);
    if matches!(
        qos.reliability,
        sys::RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT
            | sys::RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE
    ) {
        qos.reliability = sys::RMW_QOS_POLICY_RELIABILITY_RELIABLE;
    }
    if is_open(qos.durability) {
        qos.durability = sys::RMW_QOS_POLICY_DURABILITY_VOLATILE;
    }
    if matches!(
        qos.liveliness,
        sys::RMW_QOS_POLICY_LIVELINESS_SYSTEM_DEFAULT
            | sys::RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE
    ) {
        qos.liveliness = sys::RMW_QOS_POLICY_LIVELINESS_AUTOMATIC;
    }
    settle_history(&mut qos);
    qos
}

/// The quality of service of both ways of a declared service. Its depth is not what the node asked
/// for: a request or an answer is never pushed out by the next one.
pub(crate) fn of_service(asked: &Qos, contract: &EndpointContract) -> Result<Qos, String> {
    if asked.durability == sys::RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL {
        return Err("a service cannot be transient local".into());
    }
    let mut qos = resolve(asked, contract, Direction::Serve)?;
    qos.history = sys::RMW_QOS_POLICY_HISTORY_KEEP_LAST;
    qos.depth = super::calls::OPEN;
    Ok(qos)
}

/// Whether a durability is left to the middleware.
fn is_open(durability: sys::rmw_qos_durability_policy_e) -> bool {
    matches!(
        durability,
        sys::RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT
            | sys::RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE
    )
}

fn settle_history(qos: &mut Qos) {
    if qos.history == sys::RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT {
        qos.history = sys::RMW_QOS_POLICY_HISTORY_KEEP_LAST;
    }
    if qos.history == sys::RMW_QOS_POLICY_HISTORY_KEEP_LAST && qos.depth == 0 {
        qos.depth = KEEP_ALL;
    }
}

/// Whether `time` asks for something: it is neither left open nor for ever. "Best available" is
/// one nanosecond below for ever.
fn is_finite(time: &rmw_time_t) -> bool {
    const FOR_EVER: u128 = i64::MAX as u128 - 1;
    let nanos = u128::from(time.sec) * 1_000_000_000 + u128::from(time.nsec);
    nanos != 0 && nanos < FOR_EVER
}

/// The quality of service that an endpoint on a port with `contract` really has. What the node
/// left open is taken from the contract.
pub(crate) fn resolve(
    asked: &Qos,
    contract: &EndpointContract,
    direction: Direction,
) -> Result<Qos, String> {
    let mut qos = copy(asked);
    let publish = matches!(direction, Direction::Publish | Direction::Serve);
    for (what, time) in [
        ("deadline", &qos.deadline),
        ("lifespan", &qos.lifespan),
        ("liveliness lease", &qos.liveliness_lease_duration),
    ] {
        if is_finite(time) {
            return Err(format!("a finite {what} is not supported"));
        }
    }
    qos.liveliness = match qos.liveliness {
        sys::RMW_QOS_POLICY_LIVELINESS_SYSTEM_DEFAULT
        | sys::RMW_QOS_POLICY_LIVELINESS_AUTOMATIC
        | sys::RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE => sys::RMW_QOS_POLICY_LIVELINESS_AUTOMATIC,
        _ => return Err("only automatic liveliness is supported".into()),
    };
    if qos.avoid_ros_namespace_conventions {
        return Err("avoid_ros_namespace_conventions is not supported".into());
    }

    let sensor = contract.qos == QosProfile::Sensor;
    qos.reliability = match qos.reliability {
        sys::RMW_QOS_POLICY_RELIABILITY_RELIABLE
            if publish && contract.qos != QosProfile::Default =>
        {
            return Err("a reliable publisher needs `qos: default`, this port may drop".into());
        }
        asked @ (sys::RMW_QOS_POLICY_RELIABILITY_RELIABLE
        | sys::RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT) => asked,
        sys::RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT
        | sys::RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE
            if sensor =>
        {
            sys::RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT
        }
        sys::RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT
        | sys::RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE => {
            sys::RMW_QOS_POLICY_RELIABILITY_RELIABLE
        }
        _ => return Err("unknown reliability".into()),
    };

    let (kept, key) = if publish {
        (contract.retention == Retention::Last, "retention")
    } else {
        (contract.replay == Replay::Last, "replay")
    };
    let more_than_one = match qos.history {
        sys::RMW_QOS_POLICY_HISTORY_KEEP_ALL => true,
        sys::RMW_QOS_POLICY_HISTORY_KEEP_LAST => qos.depth > 1,
        sys::RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT => false,
        _ => return Err("unknown history".into()),
    };
    qos.durability = match qos.durability {
        sys::RMW_QOS_POLICY_DURABILITY_VOLATILE if kept => {
            return Err(format!(
                "it asks for volatile, and the port has `{key}: last`"
            ));
        }
        sys::RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL if !kept => {
            return Err(format!("transient local needs `{key}: last` on the port"));
        }
        asked @ (sys::RMW_QOS_POLICY_DURABILITY_VOLATILE
        | sys::RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL) => asked,
        open if is_open(open) && kept => sys::RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL,
        open if is_open(open) => sys::RMW_QOS_POLICY_DURABILITY_VOLATILE,
        _ => return Err("unknown durability".into()),
    };

    if publish && kept {
        if more_than_one {
            return Err("transient local keeps one value here: use keep last with depth 1".into());
        }
        qos.depth = 1;
    }
    settle_history(&mut qos);
    Ok(qos)
}

/// How many samples a subscription with the resolved `qos` holds.
pub(crate) fn queue_depth(qos: &Qos) -> usize {
    if qos.history == sys::RMW_QOS_POLICY_HISTORY_KEEP_ALL {
        KEEP_ALL
    } else {
        qos.depth
    }
}

exports! {
    /// Whether two endpoints of this middleware can talk. rclcpp asks this for what it delivers
    /// inside the process. Only a late value that is not kept stands between them, as for ports.
    fn rmw_qos_profile_check_compatible(
        publisher: Qos,
        subscription: Qos,
        compatibility: *mut sys::rmw_qos_compatibility_type_t,
        reason: *mut c_char,
        size: usize,
    ) -> rmw_ret_t {
        let (result, why) = match (publisher.durability, subscription.durability) {
            (
                sys::RMW_QOS_POLICY_DURABILITY_VOLATILE,
                sys::RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL,
            ) => (
                sys::RMW_QOS_COMPATIBILITY_ERROR,
                c"ERROR: Volatile publisher and transient local subscription;",
            ),
            (one, other) if is_open(one) || is_open(other) => (
                sys::RMW_QOS_COMPATIBILITY_WARNING,
                c"WARNING: The durability is left to the middleware;",
            ),
            _ => (sys::RMW_QOS_COMPATIBILITY_OK, c""),
        };
        if size > 0 {
            present(reason, "reason")?;
            // SAFETY: not null, with room for `size` characters. The text ends within them.
            unsafe { libc::snprintf(reason, size, c"%s".as_ptr(), why.as_ptr()) };
        }
        // SAFETY: null or writable.
        unsafe { put(compatibility, "compatibility", result) }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)] // tests may fail by panicking
mod tests {
    use super::*;
    use Direction::{Publish, Subscribe};
    use sys::{
        RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE as ANY_DURABILITY,
        RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT as OPEN_DURABILITY,
        RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL as TRANSIENT,
        RMW_QOS_POLICY_DURABILITY_VOLATILE as VOLATILE, RMW_QOS_POLICY_HISTORY_KEEP_ALL as ALL,
        RMW_QOS_POLICY_HISTORY_KEEP_LAST as LAST,
        RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT as OPEN_HISTORY,
        RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE as ANY_RELIABILITY,
        RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT as BEST_EFFORT,
        RMW_QOS_POLICY_RELIABILITY_RELIABLE as RELIABLE,
        RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT as OPEN_RELIABILITY,
    };

    const NONE: rmw_time_t = rmw_time_t { sec: 0, nsec: 0 };

    fn asked(reliability: u32, durability: u32, history: u32, depth: usize) -> Qos {
        Qos {
            history,
            depth,
            reliability,
            durability,
            deadline: NONE,
            lifespan: NONE,
            liveliness: 0,
            liveliness_lease_duration: NONE,
            avoid_ros_namespace_conventions: false,
        }
    }

    fn port(qos: QosProfile, last: bool) -> EndpointContract {
        EndpointContract {
            qos,
            retention: if last {
                Retention::Last
            } else {
                Retention::Volatile
            },
            replay: if last { Replay::Last } else { Replay::Live },
            ..EndpointContract::default()
        }
    }

    /// The table of `docs/design/ros2-rmw.md`, section 6.
    #[test]
    fn the_table_of_the_design() {
        let (default, sensor) = (
            port(QosProfile::Default, false),
            port(QosProfile::Sensor, false),
        );
        let last = port(QosProfile::Default, true);
        for (way, contract, reliability, durability, history, depth, accepted) in [
            (Publish, &default, RELIABLE, VOLATILE, LAST, 10, true),
            (Publish, &sensor, RELIABLE, VOLATILE, LAST, 10, false),
            (Publish, &default, BEST_EFFORT, VOLATILE, LAST, 10, true),
            (Publish, &sensor, BEST_EFFORT, VOLATILE, LAST, 10, true),
            (Publish, &last, RELIABLE, VOLATILE, LAST, 1, false),
            (Publish, &last, RELIABLE, TRANSIENT, LAST, 1, true),
            (Publish, &default, RELIABLE, TRANSIENT, LAST, 1, false),
            (Publish, &last, RELIABLE, TRANSIENT, LAST, 2, false),
            (Publish, &last, RELIABLE, TRANSIENT, ALL, 1, false),
            (Publish, &last, RELIABLE, OPEN_DURABILITY, ALL, 0, false),
            (Publish, &last, RELIABLE, ANY_DURABILITY, ALL, 0, false),
            (Publish, &last, RELIABLE, OPEN_DURABILITY, LAST, 2, false),
            (Publish, &default, RELIABLE, VOLATILE, ALL, 0, true),
            (Subscribe, &default, RELIABLE, VOLATILE, LAST, 10, true),
            (Subscribe, &default, BEST_EFFORT, VOLATILE, LAST, 10, true),
            (Subscribe, &last, RELIABLE, VOLATILE, LAST, 10, false),
            (Subscribe, &last, RELIABLE, TRANSIENT, LAST, 1, true),
            (Subscribe, &last, RELIABLE, TRANSIENT, LAST, 10, true),
            (Subscribe, &last, RELIABLE, TRANSIENT, ALL, 0, true),
            (Subscribe, &default, RELIABLE, TRANSIENT, LAST, 1, false),
        ] {
            let qos = asked(reliability, durability, history, depth);
            let result = resolve(&qos, contract, way);
            let row = format!("{contract:?} {reliability} {durability} {history} {depth}");
            assert_eq!(result.is_ok(), accepted, "{row}");
            if let Ok(actual) = result {
                assert_eq!(
                    (actual.reliability, actual.durability, actual.history),
                    (reliability, durability, history),
                    "{row}"
                );
            }
        }
    }

    #[test]
    fn a_service_has_no_durability_and_its_own_depth() {
        let contract = port(QosProfile::Default, false);
        let of = |durability| of_service(&asked(RELIABLE, durability, LAST, 10), &contract);
        for durability in [VOLATILE, OPEN_DURABILITY, ANY_DURABILITY] {
            let actual = of(durability).unwrap();
            assert_eq!((actual.durability, actual.depth), (VOLATILE, 256));
        }
        let refused = of(TRANSIENT).err();
        assert_eq!(
            refused.as_deref(),
            Some("a service cannot be transient local")
        );
    }

    #[test]
    fn what_is_left_open_is_taken_from_the_port() {
        for (reliability, durability) in [
            (OPEN_RELIABILITY, OPEN_DURABILITY),
            (ANY_RELIABILITY, ANY_DURABILITY),
        ] {
            let open = asked(reliability, durability, OPEN_HISTORY, 0);
            for way in [Publish, Subscribe] {
                let actual = resolve(&open, &port(QosProfile::Default, false), way).unwrap();
                let taken = (
                    actual.reliability,
                    actual.durability,
                    actual.history,
                    actual.depth,
                );
                assert_eq!(taken, (RELIABLE, VOLATILE, LAST, 256));
                let actual = resolve(&open, &port(QosProfile::Sensor, true), way).unwrap();
                assert_eq!(
                    (actual.reliability, actual.durability, actual.history),
                    (BEST_EFFORT, TRANSIENT, LAST)
                );
                assert_eq!(actual.depth, if way == Publish { 1 } else { 256 });
            }
        }
    }

    #[test]
    fn the_queue_is_as_deep_as_asked_and_256_for_keep_all() {
        let contract = port(QosProfile::Default, false);
        for (history, depth, expected) in [
            (LAST, 1, 1),
            (LAST, 7, 7),
            (LAST, 1000, 1000),
            (ALL, 7, 256),
            (ALL, 0, 256),
            (LAST, 0, 256),
        ] {
            let qos = asked(RELIABLE, VOLATILE, history, depth);
            let actual = resolve(&qos, &contract, Subscribe).unwrap();
            assert_eq!(queue_depth(&actual), expected);
        }
    }

    #[test]
    fn finite_times_and_manual_liveliness_are_refused_both_ways() {
        let contract = port(QosProfile::Default, false);
        let plain = || asked(RELIABLE, VOLATILE, LAST, 1);
        let second = || rmw_time_t { sec: 1, nsec: 0 };
        for way in [Publish, Subscribe] {
            for refused in [
                Qos {
                    deadline: second(),
                    ..plain()
                },
                Qos {
                    lifespan: rmw_time_t { sec: 0, nsec: 1 },
                    ..plain()
                },
                Qos {
                    liveliness_lease_duration: second(),
                    ..plain()
                },
                Qos {
                    liveliness: sys::RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_TOPIC,
                    ..plain()
                },
                Qos {
                    liveliness: sys::RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_NODE,
                    ..plain()
                },
                Qos {
                    avoid_ros_namespace_conventions: true,
                    ..plain()
                },
                Qos {
                    reliability: sys::RMW_QOS_POLICY_RELIABILITY_UNKNOWN,
                    ..plain()
                },
                Qos {
                    durability: sys::RMW_QOS_POLICY_DURABILITY_UNKNOWN,
                    ..plain()
                },
                Qos {
                    history: sys::RMW_QOS_POLICY_HISTORY_UNKNOWN,
                    ..plain()
                },
            ] {
                assert!(resolve(&refused, &contract, way).is_err());
            }
            for nsec in [854_775_806, 854_775_807] {
                let for_ever = || rmw_time_t {
                    sec: 9_223_372_036,
                    nsec,
                };
                let qos = Qos {
                    deadline: for_ever(),
                    lifespan: for_ever(),
                    liveliness_lease_duration: for_ever(),
                    liveliness: sys::RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE,
                    ..plain()
                };
                assert!(resolve(&qos, &contract, way).is_ok());
            }
        }
    }
}
