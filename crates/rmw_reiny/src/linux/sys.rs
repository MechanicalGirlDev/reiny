//! The bindings of the selected ROS 2 distribution as `sys`, and everything in which the
//! distributions differ. The rest of the crate is written once for all of them, and names nothing
//! that one of them lacks.
//!
//! ```text
//!                                  Humble                  Jazzy       Lyrical
//! messages of a service support    behind two lookups      named       named
//! discovery options                none (localhost_only)   yes         yes
//! bytes of a gid, of a request id  24, signed              16          16
//! "best available"                 none                    yes         yes
//! functions added                  -                       `jazzy`     `jazzy`, `lyrical`
//! ```

use reiny_rmw_sys::{LoadError, RosLibrary};

use super::ffi::Result;
use super::message::Message;
use super::ports::Gid;

#[cfg(feature = "humble")]
pub(crate) use reiny_rmw_sys::humble::*;
#[cfg(feature = "jazzy")]
pub(crate) use reiny_rmw_sys::jazzy::*;
#[cfg(feature = "lyrical")]
pub(crate) use reiny_rmw_sys::lyrical::*;

pub(crate) const BUILT_FOR: &str = if cfg!(feature = "humble") {
    "Humble"
} else if cfg!(feature = "jazzy") {
    "Jazzy"
} else {
    "Lyrical"
};

/// The distribution of the installed ROS, told by what each has added to `librmw`. In another than
/// [`BUILT_FOR`] the structs have other sizes, and the first call would write past them.
///
/// # Safety
/// As for [`RosLibrary::open`].
pub(crate) unsafe fn running() -> std::result::Result<&'static str, LoadError> {
    // SAFETY: passed on. The functions are only looked up.
    let rmw = unsafe { RosLibrary::open("librmw.so") }?;
    // SAFETY: as above.
    let has = |name| unsafe { rmw.symbol::<unsafe extern "C" fn()>(name) }.is_ok();
    Ok(match () {
        () if has(c"rmw_enclave_options_copy") => "Lyrical",
        () if has(c"rmw_discovery_options_init") => "Jazzy",
        () => "Humble",
    })
}

/// A gid as ROS stores it. What Humble has room for beyond ours stays zero.
pub(crate) fn stored(gid: Gid) -> [u8; RMW_GID_STORAGE_SIZE as usize] {
    let mut stored = [0; RMW_GID_STORAGE_SIZE as usize];
    stored[..gid.len()].copy_from_slice(&gid);
    stored
}

#[cfg(feature = "humble")]
pub(crate) use humble::*;
#[cfg(feature = "humble")]
mod humble {
    use reiny_rmw_sys::RosFunctions;

    use super::{Gid, Message, Result};
    use super::{
        RMW_RET_OK, rcutils_allocator_t, rmw_init_options_t, rmw_ret_t,
        rosidl_message_type_support_t as Support, rosidl_service_type_support_t as ServiceSupport,
        rosidl_typesupport_introspection_c__ServiceMembers as Members,
        rosidl_typesupport_introspection_cpp_ServiceMembers as CppMembers,
        service_type_support_callbacks_t as Callbacks,
    };
    use crate::linux::ffi::present;
    use crate::linux::message::{FASTRTPS, INTROSPECTION, look_up};

    // The values of the later distributions: no node of Humble knows them.
    pub(crate) const RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE: u32 = 4;
    pub(crate) const RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE: u32 = 4;
    pub(crate) const RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE: u32 = 5;

    pub(crate) fn writer_guid(gid: Gid) -> [i8; 16] {
        gid.map(u8::cast_signed)
    }

    // Both kinds of support start alike, so the lookup of a message serves for a service.
    same_layout!(Support, ServiceSupport: typesupport_identifier, data, func);
    same_layout!(Members, CppMembers: request_members_, response_members_);

    /// The request and the response of a service. Its handle names neither. Introspection has
    /// their field lists and the serialiser their handles, which lead to nothing else.
    ///
    /// # Safety
    /// `support` is a service type support of a loaded message library.
    pub(crate) unsafe fn messages(support: *const ServiceSupport) -> Result<[Message; 2]> {
        // SAFETY: live by the caller's word, as is what it leads to. Looking a handle up fills in
        // the field lists that it names.
        unsafe {
            let members = (*look_up(support.cast(), INTROSPECTION)?).data;
            let callbacks = (*look_up(support.cast(), FASTRTPS)?).data;
            present(members, "the field lists of the service")?;
            present(callbacks, "the serialisers of the service")?;
            let (members, callbacks) = (members.cast::<Members>(), callbacks.cast::<Callbacks>());
            Ok([
                Message::new((*members).request_members_, (*callbacks).request_members_)?,
                Message::new((*members).response_members_, (*callbacks).response_members_)?,
            ])
        }
    }

    // `localhost_only` is a number, which is copied with the other fields.
    pub(crate) unsafe fn init_discovery(
        _: &RosFunctions,
        _: *mut rmw_init_options_t,
        _: *mut rcutils_allocator_t,
    ) -> rmw_ret_t {
        RMW_RET_OK
    }

    pub(crate) unsafe fn copy_discovery(
        _: &RosFunctions,
        _: *const rmw_init_options_t,
        _: *mut rcutils_allocator_t,
        _: *mut rmw_init_options_t,
    ) -> rmw_ret_t {
        RMW_RET_OK
    }

    pub(crate) unsafe fn free_discovery(_: &RosFunctions, _: *mut rmw_init_options_t) -> rmw_ret_t {
        RMW_RET_OK
    }
}

#[cfg(not(feature = "humble"))]
pub(crate) use jazzy::*;
/// What came between Humble and Jazzy.
#[cfg(not(feature = "humble"))]
mod jazzy {
    use std::ffi::c_char;

    use reiny_rmw_sys::RosFunctions;

    use super::{Gid, Message, Result};
    use super::{
        RMW_EVENT_MESSAGE_LOST, RMW_RET_OK, rcutils_allocator_t, rmw_client_t, rmw_event_type_t,
        rmw_gid_t, rmw_init_options_t, rmw_message_info_t, rmw_node_t, rmw_ret_t,
        rmw_subscription_allocation_t, rmw_subscription_t,
        rosidl_dynamic_typesupport_dynamic_data_t,
        rosidl_dynamic_typesupport_serialization_support_t,
        rosidl_service_type_support_t as ServiceSupport,
    };
    use crate::linux::ffi::{data, put, string};
    use crate::linux::module::Module;
    use crate::linux::names::Direction::{Call, Serve};
    use crate::linux::publisher::c_gid;

    pub(crate) fn writer_guid(gid: Gid) -> Gid {
        gid
    }

    /// The request and the response of a service.
    ///
    /// # Safety
    /// `support` is a service type support of a loaded message library.
    pub(crate) unsafe fn messages(support: *const ServiceSupport) -> Result<[Message; 2]> {
        // SAFETY: a live type support. It names those of its two messages, in C and in C++.
        unsafe {
            Ok([
                Message::of((*support).request_typesupport)?,
                Message::of((*support).response_typesupport)?,
            ])
        }
    }

    /// # Safety
    /// `options` is writable, and its discovery options hold nothing that has to be freed.
    pub(crate) unsafe fn init_discovery(
        ros: &RosFunctions,
        options: *mut rmw_init_options_t,
        allocator: *mut rcutils_allocator_t,
    ) -> rmw_ret_t {
        // SAFETY: passed on; the helpers are those of the installed ROS.
        unsafe {
            let discovery = &raw mut (*options).discovery_options;
            discovery.write((ros.rmw_get_zero_initialized_discovery_options)());
            (ros.rmw_discovery_options_init)(discovery, 0, allocator)
        }
    }

    /// # Safety
    /// As for [`init_discovery`], and `from` holds initialized options.
    pub(crate) unsafe fn copy_discovery(
        ros: &RosFunctions,
        from: *const rmw_init_options_t,
        allocator: *mut rcutils_allocator_t,
        to: *mut rmw_init_options_t,
    ) -> rmw_ret_t {
        // SAFETY: passed on; the helpers are those of the installed ROS.
        unsafe {
            let (from, to) = (
                &raw const (*from).discovery_options,
                &raw mut (*to).discovery_options,
            );
            to.write((ros.rmw_get_zero_initialized_discovery_options)());
            (ros.rmw_discovery_options_copy)(from, allocator, to)
        }
    }

    /// # Safety
    /// `options` holds initialized options, whose discovery options the caller gives up.
    pub(crate) unsafe fn free_discovery(
        ros: &RosFunctions,
        options: *mut rmw_init_options_t,
    ) -> rmw_ret_t {
        // SAFETY: passed on; the helpers are those of the installed ROS.
        unsafe {
            let discovery = &raw mut (*options).discovery_options;
            // Options that were copied from none have no allocator of their own.
            if (*discovery).static_peers.is_null() {
                return RMW_RET_OK;
            }
            (ros.rmw_discovery_options_fini)(discovery)
        }
    }

    count!(rmw_count_clients, Call, Module::count_clients, true);
    count!(rmw_count_services, Serve, Module::count_servers, true);

    exports! {
        fn rmw_get_gid_for_client(client: *const rmw_client_t, to: *mut rmw_gid_t) -> rmw_ret_t {
            // SAFETY: null or a live client, and null or writable.
            unsafe { put(to, "gid", c_gid(data(client)?.calls.gid)) }
        }
    }

    #[unsafe(no_mangle)]
    extern "C" fn rmw_event_type_is_supported(event: rmw_event_type_t) -> bool {
        event == RMW_EVENT_MESSAGE_LOST
    }

    type Subscription = *const rmw_subscription_t;
    type Dynamic = *mut rosidl_dynamic_typesupport_dynamic_data_t;
    type ForSubscription = *mut rmw_subscription_allocation_t;

    unsupported! {
        "dynamic messages":
        fn rmw_take_dynamic_message(Subscription, Dynamic, *mut bool, ForSubscription);
        fn rmw_take_dynamic_message_with_info(
            Subscription, Dynamic, *mut bool, *mut rmw_message_info_t, ForSubscription
        );
        fn rmw_serialization_support_init(
            *const c_char, *mut rcutils_allocator_t,
            *mut rosidl_dynamic_typesupport_serialization_support_t
        );
    }
}

/// What came between Jazzy and Lyrical.
#[cfg(feature = "lyrical")]
mod lyrical {
    use std::ffi::c_char;

    use super::{rcutils_allocator_t, rmw_node_t, rmw_service_endpoint_info_array_t};

    // The value that Lyrical removed and no node of it knows.
    #[cfg(test)]
    pub(crate) const RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_NODE: u32 = 2;

    type Node = *const rmw_node_t;
    type Allocator = *mut rcutils_allocator_t;
    type Infos = *mut rmw_service_endpoint_info_array_t;

    unsupported! {
        "listing the endpoints of a service":
        fn rmw_get_clients_info_by_service(Node, Allocator, *const c_char, bool, Infos);
        fn rmw_get_servers_info_by_service(Node, Allocator, *const c_char, bool, Infos);
    }
}
#[cfg(all(feature = "lyrical", test))]
pub(crate) use lyrical::*;

#[cfg(test)]
mod tests {
    #[test]
    fn a_stored_gid_is_ours_and_zeros() {
        let gid = std::array::from_fn(|i| 240 + u8::try_from(i).unwrap_or(0));
        let ours = super::stored(gid);
        assert_eq!(ours[..16], gid);
        assert!(ours[16..].iter().all(|byte| *byte == 0));
        let writer = super::writer_guid(gid).map(|byte| byte.to_ne_bytes()[0]);
        assert_eq!(writer, gid);
    }
}
