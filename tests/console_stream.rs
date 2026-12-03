//! The console transport leaves standard output to the program.
#![cfg(feature = "client")]

use rustlineage::{Client, ConsoleTransport, Job, RunEvent};
use std::process::Command;

const CHILD: &str = "RUSTLINEAGE_CONSOLE_STREAM_CHILD";

#[tokio::test]
async fn console_events_go_to_standard_error() {
    if std::env::var_os(CHILD).is_some() {
        let client = Client::builder()
            .transport(ConsoleTransport::new())
            .build()
            .unwrap();
        let event = RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", "console_job"));
        client.emit(event).await.unwrap();
        return;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "console_events_go_to_standard_error",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains("console_job"), "stdout: {stdout}");
    let line = stderr
        .lines()
        .find(|l| l.contains("console_job"))
        .unwrap_or_else(|| panic!("stderr: {stderr}"));
    let json: serde_json::Value = serde_json::from_str(line).unwrap();
    assert_eq!(json["eventType"], "START");
}
