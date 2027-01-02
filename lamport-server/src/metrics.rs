//! The metrics that are read every few seconds: of the process, and of the events in memory.

use std::time::Duration;

use lamport_persistence::Store;
use lamport_telemetry::{PrometheusHandle, names, whole};
use metrics::{counter, gauge};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};
use tokio::time::MissedTickBehavior;

/// Time between two readings.
const EVERY: Duration = Duration::from_secs(5);

/// Reads these metrics until this is dropped, and frees what `collected` keeps of the others. Without it, does nothing.
pub(crate) async fn read(store: &Store, collected: Option<&PrometheusHandle>) {
    let Some(collected) = collected else {
        return std::future::pending().await;
    };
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
