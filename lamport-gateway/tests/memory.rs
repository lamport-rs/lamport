//! The memory that the results of queries use. In a file of its own, because it counts all memory of the process.

use std::alloc::{GlobalAlloc, Layout, System};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use lamport_gateway::{Commands, Limits, Queries, Query, QueryLimits, Reply};

/// The allocator of the system, which counts the bytes in use.
struct Counting;

static USED: AtomicUsize = AtomicUsize::new(0);

// SAFETY: each call is passed on unchanged to the allocator of the system, which keeps the contract.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        USED.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller keeps the contract of `alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        USED.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller keeps the contract of `dealloc`, and `alloc` got the pointer from the system.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

type Result = [u64; 15];

const RESULTS: usize = 100_000;
const SIZE: usize = size_of::<(usize, Result)>();

#[tokio::test]
async fn results_use_what_is_counted_and_nothing_once_they_are_read() {
    let queued = Commands::<(), ()>::new(Limits::default()).queued_bytes();
    let bus = Arc::new(Queries::<(), Result, ()>::new(QueryLimits::default(), queued));
    let handler = bus.connect("context", "handler");
    handler.subscribe(["name".to_owned()]).unwrap();
    handler.permit(1).unwrap();
    let query = Query {
        id: "id".to_owned(),
        name: "name".to_owned(),
        priority: 0,
        size: 1,
        body: (),
    };
    let mut asked = bus.ask("context", query, Duration::from_mins(1)).unwrap();
    assert!(handler.try_next().is_some());
    let before = USED.load(Ordering::Relaxed);
    let used = || USED.load(Ordering::Relaxed).saturating_sub(before);

    for _ in 0..RESULTS / 1_000 {
        handler.respond(1, vec![(SIZE, [7; 15]); 1_000]).unwrap();
    }
    let counted = RESULTS * SIZE;
    assert!(used() < counted + counted / 4, "{} for {counted}", used());

    // One result stays unread, and the query stays open.
    for _ in 1..RESULTS {
        let next = pin!(asked.next()).poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(next, Poll::Ready(Some(Reply::Result(_)))));
    }
    assert!(used() < 10_000, "{} after the results are read", used());
}
