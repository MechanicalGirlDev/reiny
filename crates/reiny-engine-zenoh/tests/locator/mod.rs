//! Port 0 listeners for the session tests, so concurrent runs on one host never collide.

use reiny_engine_zenoh::zenoh;
use zenoh::Wait;

/// The kernel picks the port.
pub(crate) const LISTEN: &str = "tcp/127.0.0.1:0";

/// The locator a session listening on [`LISTEN`] actually got.
pub(crate) fn locator(session: &zenoh::Session) -> String {
    session
        .info()
        .locators()
        .wait()
        .into_iter()
        .map(|locator| locator.to_string())
        .find(|locator| locator.starts_with("tcp/127.0.0.1:"))
        .expect("loopback locator")
}
