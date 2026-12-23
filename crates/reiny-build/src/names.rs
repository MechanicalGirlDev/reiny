//! The Rust names `prost-build` gives protobuf packages and messages. Its `ident`
//! module is private, so the same rules live here; `describe` needs them without
//! the `compile` feature.

use heck::{ToSnakeCase, ToUpperCamelCase};

/// `myRobot.armV2` + `Outer` + `IMUData` → `my_robot::arm_v2::outer::ImuData`.
/// Enclosing messages become modules, exactly like package segments.
pub(super) fn rust_path<'a>(modules: impl IntoIterator<Item = &'a str>, message: &str) -> String {
    let mut path: Vec<String> = modules
        .into_iter()
        .map(|segment| escape(segment.to_snake_case()))
        .collect();
    path.push(escape(message.to_upper_camel_case()));
    path.join("::")
}

/// Keywords become raw identifiers; those that cannot be are suffixed with `_`.
fn escape(ident: String) -> String {
    match ident.as_str() {
        "as" | "break" | "const" | "continue" | "else" | "enum" | "false" | "fn" | "for" | "if"
        | "impl" | "in" | "let" | "loop" | "match" | "mod" | "move" | "mut" | "pub" | "ref"
        | "return" | "static" | "struct" | "trait" | "true" | "type" | "unsafe" | "use"
        | "where" | "while" | "dyn" | "abstract" | "become" | "box" | "do" | "final" | "macro"
        | "override" | "priv" | "typeof" | "unsized" | "virtual" | "yield" | "async" | "await"
        | "try" | "gen" => format!("r#{ident}"),
        "_" | "super" | "self" | "Self" | "extern" | "crate" => format!("{ident}_"),
        _ if ident.starts_with(|c: char| c.is_numeric()) => format!("_{ident}"),
        _ => ident,
    }
}
