//! The metrics that are read every few seconds: of the process, of the events in memory, and of the subscriptions.

use std::collections::HashMap;
use std::pin::pin;
use std::time::Duration;

use lamport_persistence::{Behind, Store};
use lamport_telemetry::{ABSENT, PrometheusHandle, names, whole};
use metrics::{Gauge, counter, gauge};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::time::MissedTickBehavior;

/// Time between two readings.
const EVERY: Duration = Duration::from_secs(5);

/// Time between two readings of the subscriptions, which ask the database.
const SUBSCRIPTIONS_EVERY: Duration = Duration::from_secs(10);

/// Time after which the values of an earlier reading are no longer shown, if the database has not answered.
const SUBSCRIPTIONS_TIMEOUT: Duration = Duration::from_secs(8);

/// Reads these metrics until this is dropped, and frees what `collected` keeps of the others. Without it, does nothing.
pub(crate) async fn read(store: &Store, collected: Option<&PrometheusHandle>) {
    let Some(collected) = collected else {
        return std::future::pending().await;
    };
    // At the same time, because a database that is unreachable holds up its own metrics only.
    tokio::join!(read_server(store, collected), read_subscriptions(store));
}

async fn read_server(store: &Store, collected: &PrometheusHandle) {
    let mut due = tokio::time::interval(EVERY);
    due.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        due.tick().await;
        store.report_memory();
        let collected = collected.clone();
        // Linux reads files for this, and counts those of every connection.
        let read = tokio::task::spawn_blocking(move || {
            collected.run_upkeep();
            read_process();
        });
        let _failed = read.await;
    }
}

/// Reads how far the subscriptions are behind. Shows nothing while the database doesn't say so.
async fn read_subscriptions(store: &Store) {
    let mut shown = HashMap::new();
    let mut due = tokio::time::interval(SUBSCRIPTIONS_EVERY);
    due.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        due.tick().await;
        let mut read = pin!(store.subscriptions_behind());
        if let Ok(behind) = tokio::time::timeout(SUBSCRIPTIONS_TIMEOUT, &mut read).await {
            // The log says already that the database is unreachable.
            show(&mut shown, behind.unwrap_or_default());
        } else {
            show(&mut shown, Vec::new());
            // Given up, the statement would keep its connection, and the next one would take another.
            let _late = read.await;
        }
    }
}

/// Shows `behind`, and nothing any more of other segments in `shown`.
fn show(shown: &mut HashMap<(String, String, i64), Gauge>, behind: Vec<Behind>) {
    let mut before = std::mem::take(shown);
    for Behind {
        context,
        subscription,
        segment,
        events,
    } in behind
    {
        let key = (context, subscription, segment);
        let gauge = before.remove(&key).unwrap_or_else(|| {
            let labels = [
                ("context", key.0.clone()),
                ("subscription", key.1.clone()),
                ("segment", segment.to_string()),
            ];
            gauge!(names::SUBSCRIPTION_EVENTS_BEHIND, &labels)
        });
        gauge.set(whole(events.unsigned_abs()));
        shown.insert(key, gauge);
    }
    for gone in before.into_values() {
        gone.set(ABSENT);
    }
}

/// Reads what the process uses. What the system doesn't say keeps its value.
fn read_process() {
    let Ok(mut system) = System::new() else { return };
    let pid = Pid::from_u32(std::process::id());
    let wanted = ProcessRefreshKind::nothing().with_cpu().with_memory().without_tasks();
    system.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), false, wanted);
    let Some(process) = system.process(pid) else { return };
    counter!(names::PROCESS_CPU).absolute(process.accumulated_cpu_time() / 1000);
    gauge!(names::PROCESS_MEMORY).set(whole(process.memory()));
    gauge!(names::PROCESS_START).set(whole(process.start_time()));
    if let Some(files) = process.open_files() {
        gauge!(names::PROCESS_FILES).set(whole(files as u64));
    }
    if let Some(files) = process.open_files_limit() {
        gauge!(names::PROCESS_MAX_FILES).set(whole(files as u64));
    }
}
