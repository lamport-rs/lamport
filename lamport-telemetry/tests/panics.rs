//! Panics in the log. Alone in its file, and so in a process of its own: the hook belongs to the whole process.

use std::io;
use std::panic::catch_unwind;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use lamport_telemetry::log;

/// Whether the hook from before was called.
static FELL_BACK: AtomicBool = AtomicBool::new(false);

/// Keeps what a subscriber writes.
#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut written = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        written.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_panic_is_a_line_of_the_log_if_the_log_has_errors() {
    std::panic::set_hook(Box::new(|info| {
        // Also shows why this test fails.
        eprintln!("{info}");
        FELL_BACK.store(true, Ordering::Relaxed);
    }));
    log::panics();

    // Nothing is logged, so the panic would be lost.
    catch_unwind(|| panic!("before the log")).unwrap_err();
    assert!(
        FELL_BACK.swap(false, Ordering::Relaxed),
        "the hook from before reports it"
    );

    let written = Written::default();
    let writer = written.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let logged = tracing::subscriber::set_default(subscriber);
    catch_unwind(|| panic!("the number {} is wrong", 7)).unwrap_err();
    drop(logged);

    assert!(!FELL_BACK.load(Ordering::Relaxed), "it is reported once");
    let written = written.0.lock().unwrap();
    let line = String::from_utf8_lossy(&written);
    assert_eq!(line.matches("ERROR").count(), 1, "{line}");
    assert!(line.contains("ERROR"), "{line}");
    assert!(line.contains("a thread panicked: the number 7 is wrong"), "{line}");
    assert!(line.contains("location=lamport-telemetry/tests/panics.rs:"), "{line}");
    assert!(
        line.contains("thread=\"a_panic_is_a_line_of_the_log_if_the_log_has_errors\""),
        "{line}"
    );
}
