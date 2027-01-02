//! Types that appear behind pointers but whose layout is not part of this crate's ABI. Humble has
//! neither dynamic messages nor type descriptions and uses only the first one.
#![allow(non_camel_case_types)]

/// The Linux `uint_least16_t` used by `U16String`.
pub type uint_least16_t = u16;

macro_rules! opaque {
    ($($name:ident),+ $(,)?) => {$(
        /// Pointer-only ABI marker. This does not describe the pointee's layout.
        #[repr(C)]
        pub struct $name {
            _opaque: [u8; 0],
        }
    )+};
}

opaque!(
    rosidl_dynamic_typesupport_dynamic_data_t,
    rosidl_dynamic_typesupport_serialization_support_t,
    rosidl_runtime_c__type_description__TypeDescription,
    rosidl_runtime_c__type_description__TypeSource__Sequence,
);
