//! The CPU time of the target's containers, read from their control groups.
//!
//! What a server says of its own CPU use differs from one to the next, and some say nothing.
//! The kernel counts for every container alike, so this is the figure to compare targets by.

use std::time::{Duration, Instant};

/// How the label of a container's CPU use ends among a scenario's resources.
pub(crate) const CPU: &str = "container CPU (cores, avg)";

/// A container whose CPU use is measured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Container {
    /// What the container is to the target, such as `database`.
    name: String,
    /// A shell command that prints the `cpu.stat` of the container's control group.
    command: String,
}

/// CPU time a container has used, and when that was read.
#[derive(Debug, Clone, Copy)]
struct Reading {
    used: Duration,
    at: Instant,
}

impl Reading {
    /// Returns the cores used on average since `before`, or `None` if the CPU time went
    /// backwards: a container that was replaced in between starts counting anew.
    fn cores_since(&self, before: &Self) -> Option<f64> {
        let used = self.used.checked_sub(before.used)?;
        Some(used.as_secs_f64() / self.at.duration_since(before.at).as_secs_f64())
    }
}

/// Returns the CPU time in the `cpu.stat` of a control group.
fn cpu_time(stat: &str) -> Option<Duration> {
    let usage = stat.lines().find_map(|line| line.strip_prefix("usage_usec "))?;
    usage.trim().parse().ok().map(Duration::from_micros)
}

impl Container {
    /// Parses `name=command`.
    pub(crate) fn parse(argument: &str) -> Result<Self, String> {
        match argument.split_once('=') {
            Some((name, command)) if !name.is_empty() && !command.is_empty() => Ok(Self {
                name: name.to_owned(),
                command: command.to_owned(),
            }),
            _ => Err(format!("`{argument}` is not of the form name=command")),
        }
    }

    /// The label of this container's CPU use among a scenario's resources.
    pub(crate) fn label(&self) -> String {
        format!("{} {CPU}", self.name)
    }

    /// Returns the cores the container used on average between `from` and `until`.
    ///
    /// Read once at either end, so that measuring takes nothing from the target in between.
    pub(crate) async fn cores(&self, from: Instant, until: Instant) -> Result<f64, String> {
        tokio::time::sleep_until(from.into()).await;
        let before = self.read().await?;
        tokio::time::sleep_until(until.into()).await;
        let after = self.read().await?;
        after
            .cores_since(&before)
            .ok_or_else(|| format!("the CPU time of the {} container went backwards", self.name))
    }

    async fn read(&self) -> Result<Reading, String> {
        let started = Instant::now();
        let output = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(&self.command)
            .output()
            .await
            .map_err(|error| format!("cannot run `{}`: {error}", self.command))?;
        // The counter was read somewhere between the command's start and its end.
        let at = started + started.elapsed() / 2;
        if !output.status.success() {
            let reason = String::from_utf8_lossy(&output.stderr);
            return Err(format!("`{}` failed: {}", self.command, reason.trim()));
        }
        cpu_time(&String::from_utf8_lossy(&output.stdout))
            .map(|used| Reading { used, at })
            .ok_or_else(|| format!("`{}` printed no usage_usec", self.command))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_time_is_the_usage_of_the_whole_group() {
        let stat = "usage_usec 1500000\nuser_usec 1000000\nsystem_usec 500000\nnr_periods 0\n";
        assert_eq!(cpu_time(stat), Some(Duration::from_millis(1500)));
        assert_eq!(cpu_time("user_usec 1000000\n"), None);
        assert_eq!(cpu_time(""), None);
    }

    #[test]
    fn a_container_is_a_name_and_a_command() {
        let container = Container::parse("database=docker exec db cat a=b").expect("the argument is well formed");
        assert_eq!(container.command, "docker exec db cat a=b");
        assert_eq!(container.label(), "database container CPU (cores, avg)");
        for malformed in ["database", "=cat", "database="] {
            assert!(Container::parse(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn cores_are_the_cpu_time_used_over_the_time_between_the_readings() {
        let at = Instant::now();
        let before = Reading {
            used: Duration::from_secs(10),
            at,
        };
        let after = Reading {
            used: Duration::from_secs(13),
            at: at + Duration::from_secs(2),
        };
        assert_eq!(after.cores_since(&before), Some(1.5));
    }

    #[test]
    fn a_container_that_started_anew_has_no_cores_to_report() {
        let at = Instant::now();
        let before = Reading {
            used: Duration::from_secs(10),
            at,
        };
        let after = Reading {
            used: Duration::from_secs(1),
            at: at + Duration::from_secs(2),
        };
        assert_eq!(after.cores_since(&before), None);
    }

    #[tokio::test]
    async fn a_container_is_read_at_both_ends_of_the_window() {
        // A counter that stands still is that of an idle container, however long the command
        // takes to start.
        let container = Container {
            name: "target".to_owned(),
            command: "echo usage_usec 1500000".to_owned(),
        };
        let from = Instant::now();
        let until = from + Duration::from_millis(50);
        assert_eq!(container.cores(from, until).await, Ok(0.0));
        assert!(Instant::now() >= until, "the window was cut short");
    }

    #[tokio::test]
    async fn a_command_that_fails_is_an_error_and_not_an_idle_container() {
        for command in ["echo gone >&2; exit 1", "echo nothing of use"] {
            let container = Container {
                name: "target".to_owned(),
                command: command.to_owned(),
            };
            let now = Instant::now();
            assert!(container.cores(now, now).await.is_err(), "{command}");
        }
    }
}
