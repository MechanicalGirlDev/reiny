//! Map ordered ROS message shapes to protobuf without ROS or an engine.
//!
//! Supply the fields in `.msg` order, not counting constants. Field index `k`
//! becomes protobuf field `k + 1`. Unsigned integers use `uint32`/`uint64`;
//! signed integers use `sint32`/`sint64`. Byte, char and uint8 arrays use `bytes`;
//! other arrays use `repeated`. Bounds and narrow integer widths are enforced
//! during conversion, not carried by the protobuf descriptor or fingerprint.
//!
//! CDR1 input has a four-byte encapsulation header and may be big- or little-endian.
//! Alignment starts after the header and padding bytes are unspecified. The reader
//! accepts the header's announced tail padding (0–3 bytes) or, with zero options,
//! exactly enough otherwise-unannounced bytes to reach a four-byte boundary. Other
//! trailing bytes and encapsulations are errors; [`cdr_buffer_to_proto`] ignores what
//! follows the message. Output is little-endian with zero
//! alignment bytes and no tail padding. An empty ROS message has one synthetic CDR
//! byte, ignored on read and written as zero; it has no protobuf fields. A zero
//! CDR string length also denotes an empty string; output uses a NUL terminator.
//! A string with a NUL character inside is an error in both directions, since a ROS
//! node in C or Python would silently read only the part before it.
//!
//! Protobuf readers skip unknown fields, including well-formed groups. Singular
//! scalars, strings and byte arrays take the last value; singular messages merge.
//! Repeated values concatenate in wire order; packable fields accept both packed
//! and unpacked values. Omitted scalars and singular messages use protobuf defaults
//! (not `.msg` initializers), missing sequences are empty, and a missing nonempty
//! fixed array is a length error. Protobuf output may include default-valued fields.
//!
//! Payload lengths are checked against available input before slicing or reserving
//! storage for them. With input size `N` and `F` fields in the shape's expanded
//! tree (count each nested field at each declaration site, but not once per array
//! element), either output is at most `16 * (F + 1) * (N + 1)` bytes. Each explicitly
//! encoded element consumes at least one byte; each such element or the root can
//! contribute at most one shape tree of field overhead or defaults. In particular
//! protobuf's empty payload can produce a nonempty CDR message. Expansion can be
//! large for wide shapes with omitted fields; do not use an untrusted shape.
//! Shape nesting is bounded to 32 message levels (including the root), and unknown
//! protobuf groups and nested messages share a 32-level budget below the root.
//!
//! ```
//! use reiny_ros_map::*;
//! let shape = MessageShape { name: "std_msgs/msg/Int8", fields: &[
//!     FieldShape { name: "data", kind: FieldKind::Int8 },
//! ] };
//! let cdr = [0, 1, 0, 0, 0xff];
//! assert_eq!(proto_name(shape.name)?, "std_msgs.msg.Int8");
//! assert_eq!(ros_name("std_msgs.msg.Int8")?, shape.name);
//! let bytes = cdr_to_proto(&shape, &cdr)?;
//! assert_eq!(bytes, [8, 1]); // Field 1, zigzag(-1).
//! assert_eq!(proto_to_cdr(&shape, &bytes)?, cdr);
//! assert!(!file_descriptor_set(&shape)?.is_empty());
//! assert!(proto_source(&shape)?.contains("sint32 data = 1;"));
//! let _: Error = cdr_to_proto(&shape, &[]).unwrap_err();
//! # Ok::<(), Error>(())
//! ```
#![forbid(unsafe_code)]

mod cdr;
mod schema;
mod shape;
mod wire;

pub use cdr::{cdr_buffer_to_proto, cdr_to_proto, proto_to_cdr};
pub use schema::{file_descriptor_set, proto_source};
pub use shape::{FieldKind, FieldShape, MessageShape};

/// A refused shape or malformed or unsupported input.
#[derive(Debug)]
pub struct Error {
    reason: &'static str,
    context: String,
}

impl Error {
    fn new(reason: &'static str) -> Self {
        Self {
            reason,
            context: String::new(),
        }
    }

    fn at(mut self, name: &str) -> Self {
        use std::fmt::Write as _;
        let _ = write!(self.context, " at {name}");
        self
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.reason, self.context)
    }
}
impl std::error::Error for Error {}

/// Convert `package/msg/Type` (also `srv` and `action`) to the protobuf name.
pub fn proto_name(ros: &str) -> Result<String, Error> {
    let (p, ns, t) = shape::name_parts(ros, '/').map_err(|error| error.at(ros))?;
    Ok(format!("{p}.{ns}.{t}"))
}

/// Convert a protobuf name produced by [`proto_name`] back to its ROS name.
pub fn ros_name(proto: &str) -> Result<String, Error> {
    let (p, ns, t) = shape::name_parts(proto, '.').map_err(|error| error.at(proto))?;
    Ok(format!("{p}/{ns}/{t}"))
}
