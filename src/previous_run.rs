//! Reports how the previous PetScan process ended. One killed by SIGKILL (in
//! practice the kernel or container runtime enforcing the deployment's memory
//! limit) cannot report that itself, so its successor does.
//!
//! `run.sh` passes the previous run's exit status in [`EXIT_STATUS_VAR`].
//! On Toolforge there is no such wrapper, so the exit status is unknown, but
//! the previous process's PID comes from [`PID_FILE`], which every server
//! process overwrites at startup. The file lives in `$TOOL_DATA_DIR` when
//! that is set (the VPS's `run.sh`), so it survives a restart; on Toolforge
//! it is normally in the ephemeral working directory.

use crate::database_manager::query_timestamp;
use std::path::PathBuf;
use wikimisc::telemetry::Level;

const PID_FILE: &str = "petscan.pid";
const EXIT_STATUS_VAR: &str = "PETSCAN_PREVIOUS_EXIT";

/// The previous server process, as recorded in [`PID_FILE`].
#[derive(Debug, PartialEq, Eq)]
struct PreviousProcess {
    pid: u32,
}

impl PreviousProcess {
    fn parse(file: &str) -> Option<Self> {
        let pid = file.split_whitespace().next()?.parse().ok()?;
        Some(Self { pid })
    }
}

/// Records this process in [`PID_FILE`], then reports how the previous one
/// ended, if it did not end cleanly.
pub fn report() {
    let pid_file = pid_file_path();
    let previous = std::fs::read_to_string(&pid_file)
        .ok()
        .and_then(|file| PreviousProcess::parse(&file));
    let current = format!("{} {}", std::process::id(), query_timestamp());
    if let Err(e) = std::fs::write(&pid_file, current) {
        tracing::warn!("Could not write {}: {e}", pid_file.display());
    }

    let exit_status = std::env::var(EXIT_STATUS_VAR)
        .ok()
        .and_then(|s| s.parse().ok());
    if let Some(message) = report_message(previous.map(|p| p.pid), exit_status) {
        tracing::error!("{message}");
        wikimisc::telemetry::event(Level::Error, message);
    }
}

/// Where [`report`] keeps the previous process's PID. In `$TOOL_DATA_DIR`
/// when set (the VPS's `run.sh`), otherwise in the working directory.
fn pid_file_path() -> PathBuf {
    let data_dir = std::env::var("TOOL_DATA_DIR").ok();
    pid_file_path_in(data_dir.as_deref())
}

fn pid_file_path_in(data_dir: Option<&str>) -> PathBuf {
    match data_dir {
        Some(dir) => PathBuf::from(dir).join(PID_FILE),
        None => PathBuf::from(PID_FILE),
    }
}

/// How a process with this exit status ended; `None` for a clean exit.
fn describe_exit(status: i32) -> Option<String> {
    match status {
        0 => None,
        137 => Some(
            "was killed by SIGKILL (exit status 137), almost certainly for exceeding the memory limit"
                .to_string(),
        ),
        s if s > 128 => Some(format!("was killed by signal {} (exit status {s})", s - 128)),
        s => Some(format!("exited with status {s}")),
    }
}

/// The report on the previous process, or `None` if there is nothing to say.
fn report_message(pid: Option<u32>, exit_status: Option<i32>) -> Option<String> {
    let ending = exit_status.and_then(describe_exit)?;
    let who = match pid {
        Some(pid) => format!("The previous instance (pid {pid})"),
        None => "The previous instance".to_string(),
    };
    Some(format!("{who} {ending}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_pid_file() {
        assert_eq!(
            PreviousProcess::parse("4242 2026-10-15 16:15:21\n"),
            Some(PreviousProcess { pid: 4242 })
        );
        assert_eq!(PreviousProcess::parse("garbage"), None);
    }

    #[test]
    fn pid_file_lives_in_the_tool_data_dir_when_set() {
        assert_eq!(
            pid_file_path_in(Some("/data/project/petscan")),
            PathBuf::from("/data/project/petscan/petscan.pid")
        );
        assert_eq!(pid_file_path_in(None), PathBuf::from("petscan.pid"));
    }

    #[test]
    fn describes_exit_statuses() {
        assert_eq!(describe_exit(0), None);
        assert!(describe_exit(137).unwrap().contains("memory limit"));
        assert_eq!(
            describe_exit(134).unwrap(),
            "was killed by signal 6 (exit status 134)"
        );
        assert_eq!(describe_exit(1).unwrap(), "exited with status 1");
    }

    #[test]
    fn clean_exit_is_not_reported() {
        assert_eq!(report_message(Some(1), Some(0)), None);
        assert_eq!(report_message(Some(1), None), None);
    }

    #[test]
    fn oom_kill_is_reported() {
        let message = report_message(Some(7), Some(137)).unwrap();
        assert!(
            message.starts_with("The previous instance (pid 7) was killed by SIGKILL"),
            "{message}"
        );
    }

    #[test]
    fn missing_pid_still_reports_a_known_exit_status() {
        let message = report_message(None, Some(137)).unwrap();
        assert!(
            message.starts_with("The previous instance was killed"),
            "{message}"
        );
    }
}
