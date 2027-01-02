//! ROS messages and the protobuf that travels: the shape of a type, read once, and the conversion.
//!
//! A type support handle leads to several libraries. The serialiser of `rmw_fastrtps_cpp` takes
//! the handle as the node gave it and looks up its own; the field list stands behind the
//! introspection handle, which is looked up here. Of that only names, kinds and bounds are read:
//! its functions are C++ and may throw.

use std::collections::BTreeMap;
use std::ffi::{CStr, c_char, c_void};
use std::sync::Mutex;

use reiny_ros_map::{FieldKind, FieldShape, MessageShape, cdr_buffer_to_proto, proto_to_cdr};

use super::ffi::{Fail, Result, error_text, present, reset_error, ros, string};
use super::waiting::lock;
use super::{shim, sys};
use sys::rmw_serialized_message_t as Serialized;
use sys::rosidl_message_type_support_t as TypeSupport;
use sys::rosidl_typesupport_introspection_c__MessageMember as Member;
use sys::rosidl_typesupport_introspection_c__MessageMembers as Members;

// C and C++ describe a message with structs of the same layout, so one reader serves both.
macro_rules! same_layout {
    ($c:ty, $cpp:ty: $($field:ident),+) => {
        const _: () = assert!(std::mem::size_of::<$c>() == std::mem::size_of::<$cpp>()
            $(&& std::mem::offset_of!($c, $field) == std::mem::offset_of!($cpp, $field))+);
    };
}
same_layout!(Members, sys::rosidl_typesupport_introspection_cpp_MessageMembers:
    message_namespace_, message_name_, member_count_, members_);
same_layout!(Member, sys::rosidl_typesupport_introspection_cpp_MessageMember:
    name_, type_id_, string_upper_bound_, members_, is_array_, array_size_, is_upper_bound_);

/// Deeper than any message `reiny-ros-map` accepts.
const DEPTH: usize = 33;
/// What C and C++ put into a message without fields.
const PLACEHOLDER: &str = "structure_needs_at_least_one_member";

/// One ROS type as reiny sees it.
pub(crate) struct MessageType {
    shape: MessageShape<'static>,
    /// The protobuf name.
    pub(crate) name: String,
    pub(crate) fingerprint: u64,
    /// The encoded `FileDescriptorSet`.
    pub(crate) descriptor: Vec<u8>,
}

/// A type together with the handle that the serialiser needs.
#[derive(Clone, Copy)]
pub(crate) struct Message {
    pub(crate) ty: &'static MessageType,
    support: *const TypeSupport,
}

impl Message {
    /// Read the type behind `support`.
    ///
    /// # Safety
    /// `support` is null or a message type support of a loaded message library, which stays
    /// loaded as long as the result is used.
    pub(crate) unsafe fn of(support: *const TypeSupport) -> Result<Self> {
        present(support, "type support")?;
        // SAFETY: a live type support by the caller's word, as are those found from it.
        unsafe {
            look_up(support, FASTRTPS)?;
            let members = (*look_up(support, INTROSPECTION)?).data;
            Self::new(members.cast(), support)
        }
    }

    /// The type with this field list and a handle that the serialiser takes.
    ///
    /// # Safety
    /// Both are null or of a loaded message library, as for [`Message::of`], and of one type.
    pub(super) unsafe fn new(members: *const Members, support: *const TypeSupport) -> Result<Self> {
        // A type stays for the life of the process: a node that opens its endpoints again and
        // again must not leak one each time.
        static KNOWN: Mutex<BTreeMap<usize, &'static MessageType>> = Mutex::new(BTreeMap::new());

        present(support, "type support")?;
        present(members, "the field list of the type support")?;
        let mut known = lock(&KNOWN);
        let ty = if let Some(ty) = known.get(&members.addr()) {
            *ty
        } else {
            // SAFETY: a field list by the caller's word, the same in C and in C++.
            let ty: &'static _ = Box::leak(Box::new(unsafe { describe(members) }?));
            known.insert(members.addr(), ty);
            ty
        };
        Ok(Self { ty, support })
    }

    /// # Safety
    /// `message` points to a live ROS message of this type.
    pub(crate) unsafe fn encode(self, message: *const c_void) -> Result<Vec<u8>> {
        let ros = ros()?;
        // SAFETY: the function is that of the installed ROS. The buffer starts empty, in a zero
        // state made here: the function of rcutils for it writes to memory that threads share. All
        // of it is initialized, also what `rmw_serialize` leaves behind the message: see `zeroed`.
        unsafe {
            let mut buffer = Buffer(sys::rmw_serialized_message_t {
                buffer: std::ptr::null_mut(),
                buffer_length: 0,
                buffer_capacity: 0,
                allocator: sys::rcutils_allocator_t {
                    reallocate: Some(zeroed),
                    ..(ros.rcutils_get_default_allocator)()
                },
            });
            let to = (&raw mut buffer.0).cast();
            convert(
                ros.rmw_serialize as _,
                message,
                self.support,
                to,
                "serialize",
                &self.ty.name,
            )?;
            self.cdr_to_payload(bytes(&buffer.0)?)
        }
    }

    /// # Safety
    /// `message` points to an initialized ROS message of this type that nobody else uses.
    pub(crate) unsafe fn decode(self, payload: &[u8], message: *mut c_void) -> Result<()> {
        let ros = ros()?;
        let mut cdr = self.payload_to_cdr(payload)?;
        // SAFETY: as in `encode`. The view of `cdr` is only read, and never given back.
        unsafe {
            let view = sys::rmw_serialized_message_t {
                buffer: cdr.as_mut_ptr(),
                buffer_length: cdr.len(),
                buffer_capacity: cdr.capacity(),
                allocator: (ros.rcutils_get_default_allocator)(),
            };
            let from = (&raw const view).cast();
            convert(
                ros.rmw_deserialize as *const c_void,
                from,
                self.support,
                message,
                "deserialize",
                &self.ty.name,
            )
        }
    }

    pub(super) fn cdr_to_payload(self, bytes: &[u8]) -> Result<Vec<u8>> {
        cdr_buffer_to_proto(&self.ty.shape, bytes).map_err(|error| Fail::error(error.to_string()))
    }

    pub(super) fn payload_to_cdr(self, payload: &[u8]) -> Result<Vec<u8>> {
        proto_to_cdr(&self.ty.shape, payload).map_err(|error| Fail::error(error.to_string()))
    }
}

/// The buffer is initialized by the caller; only the logical CDR length is read.
/// SAFETY: `buffer` points to that many readable bytes when nonempty.
pub(super) unsafe fn bytes(buffer: &Serialized) -> Result<&[u8]> {
    if buffer.buffer_length > buffer.buffer_capacity || buffer.buffer_length > isize::MAX as usize {
        return Err(Fail::invalid("serialized length exceeds buffer capacity"));
    }
    if buffer.buffer_length == 0 {
        return Ok(&[]);
    }
    present(buffer.buffer, "serialized buffer")?;
    // SAFETY: the caller owns this buffer; its length and non-null pointer were checked.
    Ok(unsafe { std::slice::from_raw_parts(buffer.buffer, buffer.buffer_length) })
}

/// SAFETY: `buffer` is an initialized rcutils array, exclusively borrowed by the caller.
pub(super) unsafe fn store(buffer: &mut Serialized, cdr: &[u8]) -> Result<()> {
    if cdr.len() > buffer.buffer_capacity {
        let ros = ros()?;
        // SAFETY: rcutils owns the resize contract and uses the buffer's allocator.
        let code = unsafe { (ros.rcutils_uint8_array_resize)(buffer, cdr.len()) };
        if code != sys::RMW_RET_OK {
            return Err(Fail {
                code,
                text: error_text().unwrap_or_else(|| "cannot grow serialized buffer".into()),
            });
        }
    }
    present(buffer.buffer, "serialized buffer")?;
    // SAFETY: the buffer has enough capacity and is disjoint from this CDR vector.
    unsafe { std::ptr::copy_nonoverlapping(cdr.as_ptr(), buffer.buffer, cdr.len()) };
    buffer.buffer_length = cdr.len();
    Ok(())
}

exports! {
    fn rmw_serialize(message: *const c_void, support: *const TypeSupport, buffer: *mut Serialized) -> sys::rmw_ret_t {
        present(message, "ROS message")?;
        present(support, "type support")?;
        present(buffer, "serialized message")?;
        // SAFETY: as specified by the RMW ABI; no context or introspection is needed.
        unsafe { convert(ros()?.rmw_serialize as _, message, support, buffer.cast(), "serialize", "ROS message") }
    }

    fn rmw_deserialize(buffer: *const Serialized, support: *const TypeSupport, message: *mut c_void) -> sys::rmw_ret_t {
        present(buffer, "serialized message")?;
        present(support, "type support")?;
        present(message, "ROS message")?;
        // SAFETY: buffers and message follow the RMW ABI; reject malformed buffer metadata.
        unsafe {
            if bytes(&*buffer)?.is_empty() {
                return Err(Fail::invalid("empty serialized message"));
            }
            convert(ros()?.rmw_deserialize as _, buffer.cast(), support, message, "deserialize", "ROS message")
        }
    }
}

/// SAFETY: `function` is Fast DDS `rmw_serialize` or `rmw_deserialize`, with its ABI arguments.
unsafe fn convert(
    function: *const c_void,
    from: *const c_void,
    support: *const TypeSupport,
    to: *mut c_void,
    what: &str,
    ty: &str,
) -> Result<()> {
    // SAFETY: passed on to the exception boundary.
    let failed = match unsafe { shim::convert(function, from, support, to) } {
        Ok(sys::RMW_RET_OK) => None,
        // The C code of a message only prints that a sequence exceeds its bound.
        Ok(code) => Some((
            code,
            error_text().unwrap_or_else(|| {
                "ROS gives no reason; a sequence or string longer than its bound is one".into()
            }),
        )),
        Err(thrown) => Some((sys::RMW_RET_ERROR, thrown)),
    };
    // They leave a text behind also when they succeed: with a C++ type they look for C first.
    reset_error();
    match failed {
        None => Ok(()),
        Some((code, why)) => Err(Fail {
            code,
            text: format!("cannot {what} a {ty}: {why}"),
        }),
    }
}

/// Gives an empty buffer its memory, for `free` of the default allocator. `rmw_serialize` asks
/// once; a buffer that has memory already is not enlarged, as the new part would not be zeroed.
unsafe extern "C" fn zeroed(old: *mut c_void, size: usize, _: *mut c_void) -> *mut c_void {
    if !old.is_null() {
        return std::ptr::null_mut();
    }
    // SAFETY: allocates and touches no other memory.
    unsafe { libc::calloc(1, size) }
}

/// A buffer of ROS, given back when dropped.
struct Buffer(sys::rmw_serialized_message_t);

impl Drop for Buffer {
    fn drop(&mut self) {
        if let Ok(ros) = ros() {
            // SAFETY: in its zero state or initialized by rcutils, and not used after this.
            unsafe { (ros.rcutils_uint8_array_fini)(&raw mut self.0) };
        }
    }
}

pub(super) const FASTRTPS: &[&CStr] = &[
    c"rosidl_typesupport_fastrtps_c",
    c"rosidl_typesupport_fastrtps_cpp",
];
pub(super) const INTROSPECTION: &[&CStr] = &[
    c"rosidl_typesupport_introspection_c",
    c"rosidl_typesupport_introspection_cpp",
];

/// The handle of the first of `identifiers` that the message library offers.
///
/// # Safety
/// `support` is a live type support handle.
pub(super) unsafe fn look_up(
    support: *const TypeSupport,
    identifiers: &[&CStr],
) -> Result<*const TypeSupport> {
    // SAFETY: live by the caller's word.
    let find = unsafe { (*support).func }
        .ok_or_else(|| Fail::invalid("a type support without its lookup function"))?;
    let mut why = String::new();
    for identifier in identifiers {
        // SAFETY: the lookup function of this very handle.
        match unsafe { shim::find(find as *const c_void, support, identifier) } {
            Ok(found) if !found.is_null() => return Ok(found),
            Ok(_) => why = error_text().unwrap_or_default(),
            Err(thrown) => why = thrown,
        }
        // Not finding one is an error to ROS, and the next one is still to be tried.
        reset_error();
    }
    Err(Fail::error(format!(
        "the message package offers none of these type supports: {identifiers:?}: {why}"
    )))
}

/// # Safety
/// `members` is the field list of a loaded message library.
unsafe fn describe(members: *const Members) -> Result<MessageType> {
    // SAFETY: passed on.
    let shape = unsafe { shape(members, 0) }?;
    let refused = |error: reiny_ros_map::Error| Fail::error(error.to_string());
    let name = reiny_ros_map::proto_name(shape.name).map_err(refused)?;
    let descriptor = reiny_ros_map::file_descriptor_set(&shape).map_err(refused)?;
    let fingerprint = reiny_build::message_fingerprint(&descriptor, &name)?
        .ok_or_else(|| Fail::error(format!("{name} has no fingerprint")))?;
    Ok(MessageType {
        shape,
        name,
        fingerprint,
        descriptor,
    })
}

/// # Safety
/// `members` is the field list of a loaded message library.
unsafe fn shape(members: *const Members, depth: usize) -> Result<MessageShape<'static>> {
    present(members, "the field list of a nested message")?;
    if depth == DEPTH {
        return Err(Fail::error("a message is nested too deeply"));
    }
    // SAFETY: not null and a static table of the message library. Only the fields read here are
    // used, no function of it. The names are C strings, and there are `member_count_` members.
    unsafe {
        let name = ros_type_name(
            string((*members).message_namespace_, "a message namespace")?,
            string((*members).message_name_, "a message name")?,
        )?;
        let first = (*members).members_;
        let mut fields = Vec::new();
        for index in 0..(*members).member_count_ as usize {
            let member = first.add(index);
            let field: *const c_char = (*member).name_;
            let field = string(field, "a field name")?;
            if field == PLACEHOLDER {
                continue;
            }
            let kind = kind(member, depth).map_err(|mut fail| {
                fail.text = format!("{name}.{field}: {}", fail.text);
                fail
            })?;
            fields.push(FieldShape {
                name: String::leak(field.to_owned()),
                kind,
            });
        }
        Ok(MessageShape {
            name: String::leak(name),
            fields: Vec::leak(fields),
        })
    }
}

/// `sensor_msgs__msg` (C) or `sensor_msgs::msg` (C++), and the name of the type.
fn ros_type_name(namespace: &str, name: &str) -> Result<String> {
    let (package, kind) = namespace
        .rsplit_once("::")
        .or_else(|| namespace.rsplit_once("__"))
        .ok_or_else(|| Fail::error(format!("unknown message namespace `{namespace}`")))?;
    Ok(format!("{package}/{kind}/{name}"))
}

/// # Safety
/// `member` is a member of a field list of a loaded message library.
unsafe fn kind(member: *const Member, depth: usize) -> Result<FieldKind<'static>> {
    use sys as t;
    // SAFETY: live by the caller's word, and the handle of a nested message leads to its list.
    let (id, bound, nested, is_array, size, bounded) = unsafe {
        (
            (*member).type_id_,
            (*member).string_upper_bound_,
            (*member).members_,
            (*member).is_array_,
            (*member).array_size_,
            (*member).is_upper_bound_,
        )
    };
    let limit = |limit: usize| {
        u32::try_from(limit).map_err(|_| Fail::error(format!("a bound of {limit} is too large")))
    };
    let element = match id {
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_BOOLEAN => FieldKind::Bool,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_CHAR
        | t::rosidl_typesupport_introspection_cpp_ROS_TYPE_OCTET
        | t::rosidl_typesupport_introspection_cpp_ROS_TYPE_UINT8 => FieldKind::UInt8,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_UINT16 => FieldKind::UInt16,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_UINT32 => FieldKind::UInt32,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_UINT64 => FieldKind::UInt64,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_INT8 => FieldKind::Int8,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_INT16 => FieldKind::Int16,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_INT32 => FieldKind::Int32,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_INT64 => FieldKind::Int64,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_FLOAT => FieldKind::Float32,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_DOUBLE => FieldKind::Float64,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_LONG_DOUBLE => FieldKind::LongDouble,
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_STRING => {
            FieldKind::String(if bound == 0 {
                None
            } else {
                Some(limit(bound)?)
            })
        }
        t::rosidl_typesupport_introspection_cpp_ROS_TYPE_MESSAGE => {
            present(nested, "the type support of a nested message")?;
            // SAFETY: the handle in an introspection table is one of introspection itself.
            let nested = unsafe { shape((*nested).data.cast(), depth + 1) }?;
            FieldKind::Message(Box::leak(Box::new(nested)))
        }
        _ => {
            return Err(Fail::error(
                "wide strings and characters cannot be converted",
            ));
        }
    };
    if !is_array {
        return Ok(element);
    }
    let element = Box::leak(Box::new(element));
    Ok(match (size, bounded) {
        (0, _) => FieldKind::Sequence(element, None),
        (size, true) => FieldKind::Sequence(element, Some(limit(size)?)),
        (size, false) => FieldKind::Array(element, limit(size)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn c_and_cpp_namespaces_give_the_ros_name() {
        for namespace in ["sensor_msgs__msg", "sensor_msgs::msg"] {
            let name = ros_type_name(namespace, "LaserScan").ok();
            assert_eq!(name.as_deref(), Some("sensor_msgs/msg/LaserScan"));
        }
        assert!(ros_type_name("msg", "LaserScan").is_err());
    }
}

#[cfg(test)]
mod serialized_tests {
    use super::*;

    #[test]
    fn length_cannot_exceed_reported_capacity() {
        // Back both claimed bytes so the deliberate guard-removal mutant is safe to run.
        let mut allocation = [0_u8; 2];
        let buffer = Serialized {
            buffer: allocation.as_mut_ptr(),
            buffer_length: 2,
            buffer_capacity: 1,
            // SAFETY: an unused allocator may have null function pointers and state.
            allocator: unsafe { std::mem::zeroed() },
        };
        // SAFETY: both bytes exist and remain live; the metadata is deliberately inconsistent.
        let result = unsafe { bytes(&buffer) };
        assert!(matches!(
            result,
            Err(Fail {
                code: sys::RMW_RET_INVALID_ARGUMENT,
                ..
            })
        ));
    }
}
