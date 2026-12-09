//! Optional external perf recording. Does not change host permissions.
use serde_json::{json, Value};
use std::{
    fs::{self, File},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

pub struct Recording {
    child: Option<Child>,
    directory: std::path::PathBuf,
    error: Option<String>,
}
impl Recording {
    pub fn start(root: &Path, label: &str, pid: u32) -> Self {
        let directory = root.join(format!("{label}-{pid}-{}", uuid::Uuid::new_v4()));
        let result = (|| -> std::io::Result<Child> {
            fs::create_dir_all(&directory)?;
            let log = File::create(directory.join("perf.log"))?;
            Command::new("perf")
                .args([
                    "record",
                    "-F",
                    "99",
                    "-e",
                    "cpu-clock",
                    "--call-graph",
                    "dwarf,8192",
                    "-p",
                    &pid.to_string(),
                    "-o",
                ])
                .arg(directory.join("perf.data"))
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(log)
                .spawn()
        })();
        match result {
            Ok(child) => Self {
                child: Some(child),
                directory,
                error: None,
            },
            Err(error) => Self {
                child: None,
                directory,
                error: Some(error.to_string()),
            },
        }
    }

    pub fn finish(mut self) -> Value {
        let mut status = None;
        if let Some(mut child) = self.child.take() {
            match child.try_wait() {
                Ok(Some(exit)) => status = Some(exit),
                Ok(None) => {
                    // SIGINT lets perf flush its data and build-id metadata.
                    let _ = Command::new("kill")
                        .args(["-INT", &child.id().to_string()])
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        match child.try_wait() {
                            Ok(Some(exit)) => {
                                status = Some(exit);
                                break;
                            }
                            Ok(None) if Instant::now() < deadline => {
                                thread::sleep(Duration::from_millis(20))
                            }
                            _ => {
                                let _ = child.kill();
                                let _ = child.wait();
                                self.error = Some("perf did not stop within 5 seconds".into());
                                break;
                            }
                        }
                    }
                }
                Err(error) => {
                    self.error = Some(error.to_string());
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }
        let log = fs::read_to_string(self.directory.join("perf.log")).unwrap_or_default();
        json!({
            "directory": self.directory,
            "exit_code": status.and_then(|s| s.code()),
            "success": status.is_some_and(|s| s.success()) && self.error.is_none(),
            "error": self.error, "log": log,
            "sample_hz": 99, "event": "cpu-clock", "call_graph": "dwarf,8192",
            "note": "perf.data is a sampled CPU call-stack recording, not an SVG flamegraph",
        })
    }
}
impl Drop for Recording {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
