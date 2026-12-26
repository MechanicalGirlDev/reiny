use super::*;
use std::ffi::{CStr, CString};

#[test]
fn registry_ownership_and_pointer_errors() {
    // SAFETY: all non-NULL pointers below reference live aligned test values;
    // dangling input is rejected by its length before dereferencing.
    unsafe {
        let mut bus = 0;
        assert_eq!(reiny_local_bus_new(&raw mut bus), 0);
        let mut session = 99;
        let id = CString::new("sender").unwrap();
        let domain = CString::new("test").unwrap();
        assert_eq!(
            reiny_local_bus_connect(
                bus,
                id.as_ptr(),
                domain.as_ptr(),
                std::ptr::null(),
                &raw mut session,
            ),
            -1
        );
        assert_eq!(session, 99);
        let mut len = 99;
        assert_eq!(reiny_buffer_len(bus, &raw mut len), -1);
        assert_eq!(len, 99);
        assert_eq!(reiny_release(bus), 0);
        assert_eq!(reiny_release(bus), -1);
        assert_eq!(reiny_release(0), -1);
        assert_eq!(reiny_local_bus_new(std::ptr::null_mut()), -1);
        assert!(text(std::ptr::null()).is_err());
        assert!(bytes(std::ptr::null(), 1).is_err());
        assert!(bytes(std::ptr::dangling(), isize::MAX.unsigned_abs() + 1).is_err());
        assert!(text([255u8, 0].as_ptr().cast()).is_err());
        assert_eq!(bytes(std::ptr::null(), 0).unwrap(), Vec::<u8>::new());
        let id = insert(Object::Buffer(Arc::new(vec![0, 255, 0]))).unwrap();
        let mut data = std::ptr::null();
        assert_eq!(reiny_buffer_len(id, &raw mut len), 0);
        assert_eq!(reiny_buffer_data(id, &raw mut data), 0);
        assert_eq!(std::slice::from_raw_parts(data, len), &[0, 255, 0]);
        assert_eq!(reiny_release(id), 0);
        let next = insert(Object::Buffer(Arc::new(vec![]))).unwrap();
        assert!(next > id);
        assert_eq!(reiny_release(next), 0);
    }
}

#[test]
fn getters_return_independent_owned_buffers() {
    // SAFETY: output pointers refer to distinct live aligned local values.
    unsafe {
        let message = insert(Object::Message(Arc::new(Message {
            payload: vec![0, 255, 0],
            source: "sender".into(),
            source_port: "out".into(),
            schema: Some(42),
            timestamp: None,
        })))
        .unwrap();
        let mut payload = 0;
        let mut source = 0;
        let mut source_port = 0;
        let mut has = 99;
        let mut value = 99;
        assert_eq!(
            reiny_message_schema(message, &raw mut has, &raw mut value),
            0
        );
        assert_eq!((has, value), (1, 42));
        assert_eq!(
            reiny_message_timestamp(message, &raw mut has, &raw mut value),
            0
        );
        assert_eq!((has, value), (0, 0));
        assert_eq!(reiny_message_payload(message, &raw mut payload), 0);
        assert_eq!(reiny_message_source(message, &raw mut source), 0);
        assert_eq!(reiny_message_source_port(message, &raw mut source_port), 0);
        assert_eq!(reiny_release(message), 0);
        assert_eq!(*buffer(payload).unwrap(), [0, 255, 0]);
        assert_eq!(*buffer(source).unwrap(), b"sender");
        assert_eq!(*buffer(source_port).unwrap(), b"out");
        assert_eq!(reiny_release(payload), 0);
        assert_eq!(reiny_release(source), 0);
        assert_eq!(reiny_release(source_port), 0);
    }
}

#[test]
fn panic_is_an_error() {
    assert_eq!(boundary(|| panic!("test panic")), -1);
    // SAFETY: the thread-local error remains valid until the next bridge call.
    unsafe {
        assert!(
            CStr::from_ptr(reiny_last_error())
                .to_str()
                .unwrap()
                .contains("panic")
        );
    }
    assert_eq!(boundary(|| Ok(())), 0);
    // SAFETY: the error pointer is consumed before any further bridge call.
    unsafe {
        assert_eq!(CStr::from_ptr(reiny_last_error()).to_bytes(), b"");
    }
}

/// A buffer nobody reads gives up its oldest samples and says so, also while a receive waits,
/// after a shutdown, and never on a handle that is gone.
#[test]
#[allow(clippy::similar_names)]
fn subscription_stats_count_a_real_drop() {
    const SENT: u64 = 300; // the default fifo holds 256
    let fixture = |name: &str| {
        let path = format!(
            "{}/../../bindings/fixtures/{name}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        CString::new(path).unwrap()
    };
    let text = |value: &str| CString::new(value).unwrap();
    // SAFETY: all pointers refer to live aligned local values or NUL-terminated strings.
    unsafe {
        let (mut bus, mut sender, mut receiver, mut publisher, mut subscription) = (0, 0, 0, 0, 0);
        assert_eq!(reiny_local_bus_new(&raw mut bus), 0);
        for (id, out) in [("sender", &raw mut sender), ("receiver", &raw mut receiver)] {
            let (name, domain, path) = (text(id), text("stats"), fixture(id));
            let status =
                reiny_local_bus_connect(bus, name.as_ptr(), domain.as_ptr(), path.as_ptr(), out);
            assert_eq!(status, 0);
        }
        let (input, output, ty) = (text("in"), text("out"), text("Binary"));
        let status = reiny_session_subscriber(
            receiver,
            input.as_ptr(),
            ty.as_ptr(),
            42,
            &raw mut subscription,
        );
        assert_eq!(status, 0);
        let status =
            reiny_session_publisher(sender, output.as_ptr(), ty.as_ptr(), 42, &raw mut publisher);
        assert_eq!(status, 0);
        assert_eq!(reiny_session_ready(sender), 0);
        assert_eq!(reiny_session_ready(receiver), 0);
        let stats = || {
            let (mut received, mut dropped) = (99, 99);
            let status =
                reiny_subscription_stats(subscription, &raw mut received, &raw mut dropped);
            assert_eq!(status, 0);
            (received, dropped)
        };
        assert_eq!(stats(), (0, 0));

        for _ in 0..SENT {
            assert_eq!(reiny_publisher_send(publisher, [1].as_ptr(), 1), 0);
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while stats() != (SENT, SENT - 256) {
            assert!(std::time::Instant::now() < deadline, "{:?}", stats());
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(stats(), (SENT, SENT - 256));
        let mut read = 0;
        loop {
            let mut message = 0;
            assert_eq!(
                reiny_subscription_receive(subscription, 100, &raw mut message),
                0
            );
            if message == 0 {
                break;
            }
            assert_eq!(reiny_release(message), 0);
            read += 1;
        }
        assert_eq!(read, 256);
        assert_eq!(stats(), (SENT, SENT - 256), "reading changes neither");

        let waiting = std::thread::spawn(move || {
            let mut message = 0;
            reiny_subscription_receive(subscription, 10_000, &raw mut message)
        });
        std::thread::sleep(std::time::Duration::from_millis(200));
        let began = std::time::Instant::now();
        assert_eq!(stats(), (SENT, SENT - 256));
        assert!(began.elapsed() < std::time::Duration::from_secs(2));
        assert!(!waiting.is_finished(), "the receive is still waiting");
        assert_eq!(reiny_session_shutdown(receiver), 0);
        assert_eq!(waiting.join().unwrap(), 0);
        assert_eq!(stats(), (SENT, SENT - 256), "after a shutdown");

        let (mut received, mut dropped) = (7, 7);
        for status in [
            reiny_subscription_stats(subscription, std::ptr::null_mut(), &raw mut dropped),
            reiny_subscription_stats(subscription, &raw mut received, std::ptr::null_mut()),
            reiny_subscription_stats(bus, &raw mut received, &raw mut dropped),
        ] {
            assert_eq!(status, -1);
        }
        assert_eq!(reiny_release(subscription), 0);
        let status = reiny_subscription_stats(subscription, &raw mut received, &raw mut dropped);
        assert_eq!(status, -1);
        assert_eq!(
            (received, dropped),
            (7, 7),
            "outputs change only on success"
        );
        for handle in [publisher, sender, receiver, bus] {
            assert_eq!(reiny_release(handle), 0);
        }
    }
}
