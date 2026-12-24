# Async and concurrency

## Contents
- Runtime
- Spawning tasks
- Graceful shutdown
- select
- Blocking and CPU-bound work
- Locks
- Channels
- Retries and timeouts

## Runtime

tokio, multi-threaded. Binaries build the runtime explicitly in `main` when they need to
configure it (thread names, worker count); libraries never create a runtime and never call
`block_on`. Library async functions take what they need as arguments and leave spawning to the
caller where practical.

## Spawning tasks

Every `tokio::spawn` needs an answer to three questions:

1. **How does it stop?** It listens for a shutdown signal (next section) or ends when its input
   channel closes.
2. **What happens if it panics?** tokio swallows a task panic unless something awaits the
   `JoinHandle`. For tasks the system cannot run without, wrap the future so a panic aborts the
   process instead of leaving it half-alive:
   ```rust
   /// Aborts the whole process if `f` panics.
   pub fn abort_on_panic<F, A>(f: F) -> impl Future<Output = A> + Send + 'static
   where
       F: Future<Output = A> + Send + 'static,
   {
       use futures::FutureExt;
       std::panic::AssertUnwindSafe(f).catch_unwind().map(|result| match result {
           Ok(value) => value,
           Err(_) => {
               // record the panic through the project's logging before exiting
               std::process::abort()
           }
       })
   }

   tokio::spawn(abort_on_panic(async move { worker.run().await }));
   ```
   For tasks that may fail independently, keep the `JoinHandle` and handle the `JoinError`.
3. **Who owns its errors?** A task returning `Result` must have its handle awaited, or log the
   error before returning. A dropped handle with an `Err` inside is a silent failure.

Give each task a tracing span (`.instrument(info_span!("replicator", %table))`) so its logs are
attributable.

## Graceful shutdown

A small channel built on `tokio::sync::watch`: one sender, any number of cloneable receivers.

```rust
use std::time::Duration;
use tokio::sync::watch;

pub fn channel() -> (ShutdownSender, ShutdownReceiver) {
    let (tx, rx) = watch::channel(());
    (ShutdownSender(tx), ShutdownReceiver(rx))
}

#[derive(Debug)]
pub struct ShutdownSender(watch::Sender<()>);

impl ShutdownSender {
    /// Signals shutdown and waits until every receiver has been dropped.
    pub async fn shutdown(self) {
        // Fails only if every receiver is already gone, which is the goal.
        let _ = self.0.send(());
        self.0.closed().await;
    }

    /// Like [`shutdown`](Self::shutdown), bounded by `timeout`.
    ///
    /// # Panics
    ///
    /// Panics if the receivers are not all dropped within `timeout`.
    pub async fn shutdown_timeout(self, timeout: Duration) {
        if tokio::time::timeout(timeout, self.shutdown()).await.is_err() {
            panic!("shutdown timed out: is every ShutdownReceiver listening for the signal?");
        }
    }
}

#[derive(Clone, Debug)]
pub struct ShutdownReceiver(watch::Receiver<()>);

impl ShutdownReceiver {
    pub async fn recv(&mut self) {
        let _ = self.0.changed().await;
    }
}
```

```rust
let (shutdown_tx, mut shutdown_rx) = shutdown::channel();

tokio::spawn(async move {
    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                // flush, close connections, persist state
                break;
            }
            item = work_rx.recv() => {
                let Some(item) = item else { break };
                handle(item).await;
            }
        }
    }
});

// at exit
shutdown_tx.shutdown_timeout(Duration::from_secs(20)).await;
```

Why it is built this way:

- `sender.closed()` resolves when all receivers are gone, so `shutdown()` waits for tasks to
  finish their cleanup without tracking a single `JoinHandle`.
- The timeout exists because a task that never checks its receiver would hang shutdown forever.
  The panic message points straight at that bug.
- Pass a cloned receiver into every long-lived task and every task it spawns.

`tokio_util::sync::CancellationToken` is the off-the-shelf equivalent and is fine for
self-contained subsystems; use one mechanism per subsystem. The binary's `main` listens for both
ctrl-c and SIGTERM and then triggers shutdown.

## select

- Each branch future is dropped when another branch wins, so branches must be **cancel-safe**.
  Channel `recv`, `sleep`, and shutdown `recv` are; a future that has partially read from a
  socket or partially written is not. For that kind, create the future once outside the loop,
  `tokio::pin!` it, and select on `&mut fut`.
- Put the shutdown branch first, and add `biased;` when order matters (shutdown should win over
  more work).
- `tokio::select!` expands to code containing `unreachable!`/`panic!`. In modules that deny those
  clippy lints, wrap it once instead of loosening the lint for the module:
  ```rust
  #[macro_export]
  macro_rules! select {
      ($($args:tt)*) => {
          #[allow(clippy::unreachable, clippy::panic)]
          { tokio::select!($($args)*) }
      };
  }
  ```

## Blocking and CPU-bound work

Async worker threads must not be held for long.

- **Blocking calls** (synchronous file or database I/O, heavy compression): `spawn_blocking`,
  and convert the `JoinError`:
  ```rust
  let rows = tokio::task::spawn_blocking(move || compute(input))
      .await
      .map_err(|e| internal_err!("spawn_blocking failed: {e}"))??;
  ```
- **Long loops inside an async fn**: yield cooperatively. `tokio::task::consume_budget().await`
  at the top of each iteration yields only when the task has used up its budget, so it costs
  almost nothing; `yield_now().await` yields unconditionally. Neither is needed if the loop
  already awaits a tokio channel or mutex, which do this themselves.
- **Parallel CPU work**: a `rayon` pool, bridged with a oneshot channel.

## Locks

| Need | Use |
| --- | --- |
| Short critical section, never held across `.await` | `parking_lot::Mutex` / `RwLock` (or `std::sync`) |
| Must hold across `.await` | `tokio::sync::Mutex` |
| Read-mostly shared value replaced wholesale | `Arc` swap, `watch` channel, or a concurrent map |
| Counters and flags | atomics |

A synchronous guard held across an `.await` can deadlock the runtime and makes the future
non-`Send`; scope the guard in a block so it drops before the await. State the lock ordering in
a comment wherever two locks are taken together. Prefer giving state to a single owning task and
talking to it over a channel when several tasks would otherwise share a mutex.

## Channels

- `mpsc` **bounded** by default: the bound is backpressure. Use unbounded only where the sender
  cannot await and volume is known to be small, and say so in a comment.
- `oneshot` for request/response to an owning task.
- `watch` for "latest value" (config, shutdown, leader state).
- `broadcast` for fan-out of events where slow receivers may lag; handle `Lagged`.
- A closed channel is a normal shutdown path: treat `None`/`Err(Closed)` as "stop", not as a
  panic.

## Retries and timeouts

- Wrap every network operation that could hang in `tokio::time::timeout`, and map the elapsed
  error to a typed timeout variant.
- Retry transient failures with exponential backoff (`delay = base * factor^attempt`) and a cap
  on attempts. Decide retryability from the error (an `is_transient()` method on the error type),
  not by retrying everything.
- Never retry non-idempotent operations blindly.
