//! Local Linux /proc sampling. Unsupported or unavailable counters remain null.
use serde_json::{json, Value};
use std::{
    fs,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

pub struct Histogram {
    buckets: [u64; 65],
    count: u64,
    sum: u128,
    max: u64,
}
impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: [0; 65],
            count: 0,
            sum: 0,
            max: 0,
        }
    }
}
impl Histogram {
    pub fn record(&mut self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        let bucket = if us == 0 {
            0
        } else {
            (64 - us.leading_zeros()) as usize
        };
        self.buckets[bucket] += 1;
        self.count += 1;
        self.sum += us as u128;
        self.max = self.max.max(us);
    }

    fn percentile(&self, percent: u64) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        let rank = (self.count as u128 * percent as u128).div_ceil(100);
        let mut count = 0u128;
        for (index, n) in self.buckets.iter().enumerate() {
            count += *n as u128;
            if count >= rank {
                return Some(if index == 64 {
                    u64::MAX
                } else {
                    (1u64 << index) - 1
                });
            }
        }
        None
    }

    pub fn report(&self) -> Value {
        json!({
            "samples": self.count, "p50_upper_us": self.percentile(50),
            "p95_upper_us": self.percentile(95), "p99_upper_us": self.percentile(99),
            "max_us": if self.count > 0 { Some(self.max) } else { None },
            "mean_us": if self.count > 0 { Some(self.sum as f64 / self.count as f64) } else { None },
        })
    }
}

struct Process {
    user_ticks: u64,
    system_ticks: u64,
    identity: u64,
    rss_bytes: Option<u64>,
}
fn process(pid: u32) -> Option<Process> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // comm can contain spaces and parentheses. Fields following it start at 3.
    let fields: Vec<_> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let number = |i: usize| fields.get(i)?.parse::<u64>().ok();
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok();
    let rss_bytes = status
        .as_deref()
        .and_then(|s| {
            s.lines()
                .find(|line| line.starts_with("VmRSS:"))?
                .split_whitespace()
                .nth(1)?
                .parse::<u64>()
                .ok()
        })
        .map(|n| n * 1024);
    Some(Process {
        user_ticks: number(11)?,
        system_ticks: number(12)?,
        identity: number(19)?,
        rss_bytes,
    })
}

fn network(interface: &str) -> Option<[u64; 6]> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let data = fs::read_to_string("/proc/net/dev").ok()?;
    parse_network(&data, interface)
}

fn parse_network(data: &str, interface: &str) -> Option<[u64; 6]> {
    for line in data.lines() {
        let Some((name, fields)) = line.split_once(':') else {
            continue;
        };
        if name.trim() == interface {
            let fields: Vec<_> = fields.split_whitespace().collect();
            let number = |i: usize| fields.get(i)?.parse::<u64>().ok();
            return Some([
                number(0)?,
                number(1)?,
                number(3)?,
                number(8)?,
                number(9)?,
                number(11)?,
            ]);
        }
    }
    None
}

fn udp_counters() -> Option<std::collections::BTreeMap<String, u64>> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let data = fs::read_to_string("/proc/net/snmp").ok()?;
    parse_udp_counters(&data)
}

fn parse_udp_counters(data: &str) -> Option<std::collections::BTreeMap<String, u64>> {
    let mut lines = data.lines().filter(|line| line.starts_with("Udp:"));
    let keys: Vec<_> = lines.next()?.split_whitespace().skip(1).collect();
    let values: Vec<_> = lines.next()?.split_whitespace().skip(1).collect();
    if keys.is_empty() || keys.len() != values.len() {
        return None;
    }
    keys.into_iter()
        .zip(values)
        .map(|(key, value)| Some((key.to_owned(), value.parse().ok()?)))
        .collect()
}

fn process_report(
    pid: u32,
    start: Option<Process>,
    end: Option<Process>,
    peak: Option<u64>,
    hz: Option<f64>,
    elapsed: f64,
) -> Value {
    let cpu_parts = start.as_ref().zip(end.as_ref()).and_then(|(a, b)| {
        if a.identity != b.identity {
            return None;
        }
        let hz = hz.filter(|hz| hz.is_finite() && *hz > 0.0)?;
        if !elapsed.is_finite() || elapsed <= 0.0 {
            return None;
        }
        let scale = 100.0 / hz / elapsed;
        Some((
            b.user_ticks.checked_sub(a.user_ticks)? as f64 * scale,
            b.system_ticks.checked_sub(a.system_ticks)? as f64 * scale,
        ))
    });
    json!({
        "pid": pid, "cpu_percent_one_core": cpu_parts.map(|(u, s)| u + s),
        "user_cpu_percent_one_core": cpu_parts.map(|(u, _)| u),
        "system_cpu_percent_one_core": cpu_parts.map(|(_, s)| s),
        "rss_start_bytes": start.and_then(|p| p.rss_bytes),
        "rss_end_bytes": end.and_then(|p| p.rss_bytes),
        "rss_sampled_peak_bytes": peak,
    })
}

pub struct Monitor {
    stop: mpsc::Sender<()>,
    worker: thread::JoinHandle<Value>,
}
impl Monitor {
    pub fn start(relay_pid: Option<u32>, interface: Option<String>) -> Self {
        let hz = if cfg!(target_os = "linux") {
            std::process::Command::new("getconf")
                .arg("CLK_TCK")
                .output()
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .and_then(|s| s.trim().parse::<f64>().ok())
                .filter(|n| n.is_finite() && *n > 0.0)
        } else {
            None
        };
        let pid = std::process::id();
        let initial = process(pid);
        let relay_initial = relay_pid.and_then(process);
        let net_initial = interface.as_deref().and_then(network);
        let udp_initial = udp_counters();
        let mut thread_cpu = ThreadCpu::new(pid);
        let mut relay_thread_cpu = relay_pid.map(ThreadCpu::new);
        let started = Instant::now();
        let (stop, receiver) = mpsc::channel();
        let worker = thread::spawn(move || {
            let mut peak = initial.as_ref().and_then(|p| p.rss_bytes);
            let mut relay_peak = relay_initial.as_ref().and_then(|p| p.rss_bytes);
            loop {
                let stopped = !matches!(
                    receiver.recv_timeout(Duration::from_secs(1)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                );
                thread_cpu.sample(pid);
                if let (Some(pid), Some(cpu)) = (relay_pid, relay_thread_cpu.as_mut()) {
                    cpu.sample(pid);
                }
                peak = peak.max(process(pid).and_then(|p| p.rss_bytes));
                relay_peak = relay_peak.max(relay_pid.and_then(process).and_then(|p| p.rss_bytes));
                if stopped {
                    break;
                }
            }
            let end = process(pid);
            let relay_end = relay_pid.and_then(process);
            peak = peak.max(end.as_ref().and_then(|p| p.rss_bytes));
            relay_peak = relay_peak.max(relay_end.as_ref().and_then(|p| p.rss_bytes));
            let net_end = interface.as_deref().and_then(network);
            let udp_report = udp_initial.zip(udp_counters()).map(|(a, b)| {
                let delta: std::collections::BTreeMap<_, _> = b.iter().map(|(key, value)| {
                    (key.clone(), a.get(key).and_then(|old| value.checked_sub(*old)))
                }).collect();
                json!({ "scope": "load_generator_network_namespace", "window": "publishing_only", "counters": delta,
                    "note": "all UDP traffic in this network namespace; same-host Relay included only if it shares this namespace; counters overlap (e.g. InErrors/RcvbufErrors)" })
            });
            let seconds = started.elapsed().as_secs_f64();
            let delta = net_initial.zip(net_end).and_then(|(a, b)| {
                b.into_iter()
                    .zip(a)
                    .map(|(end, start)| end.checked_sub(start))
                    .collect::<Option<Vec<_>>>()
            });
            json!({
                "platform": std::env::consts::OS, "source": "linux_proc",
                "window": "publishing_only", "sample_interval_ms": 1000,
                "elapsed_seconds": seconds, "logical_cpus": thread::available_parallelism().ok().map(|n| n.get()),
                "load_generator": process_report(pid, initial, end, peak, hz, seconds),
                "relay": relay_pid.map(|p| process_report(p, relay_initial, relay_end, relay_peak, hz, seconds)),
                "network": interface.map(|name| json!({
                    "interface": name, "scope": "whole_local_interface",
                    "rx_bytes": delta.as_ref().map(|d| d[0]), "tx_bytes": delta.as_ref().map(|d| d[3]),
                    "rx_packets": delta.as_ref().map(|d| d[1]),
                    "rx_drops": delta.as_ref().map(|d| d[2]),
                    "tx_packets": delta.as_ref().map(|d| d[4]),
                    "tx_drops": delta.as_ref().map(|d| d[5]),
                    "rx_mbps": delta.as_ref().map(|d| d[0] as f64 * 8.0 / seconds / 1e6),
                    "tx_mbps": delta.as_ref().map(|d| d[3] as f64 * 8.0 / seconds / 1e6),
                })),
                "udp_namespace": udp_report,
                "load_generator_threads": thread_cpu.report(hz, seconds),
                "relay_threads": relay_thread_cpu.map(|cpu| cpu.report(hz, seconds)),
                "note": "null means unconfigured, unsupported or unavailable; RSS peak is sampled; CPU 100% = one core",
            })
        });
        Self { stop, worker }
    }

    pub fn finish(self) -> Value {
        let _ = self.stop.send(());
        self.worker
            .join()
            .unwrap_or_else(|_| json!({"error": "resource monitor failed"}))
    }
}

struct ThreadCpu {
    baseline: std::collections::HashMap<(u32, u64), u64>,
    totals: std::collections::HashMap<(u32, u64), (String, u64)>,
    reads: u64,
    errors: u64,
}
impl ThreadCpu {
    fn new(pid: u32) -> Self {
        let mut result = Self {
            baseline: Default::default(),
            totals: Default::default(),
            reads: 0,
            errors: 0,
        };
        result.sample(pid);
        result
    }

    fn sample(&mut self, pid: u32) {
        let Ok(entries) = fs::read_dir(format!("/proc/{pid}/task")) else {
            self.errors += 1;
            return;
        };
        self.reads += 1;
        for entry in entries.flatten() {
            let parsed = (|| -> Option<_> {
                let tid = entry.file_name().to_str()?.parse::<u32>().ok()?;
                let text = fs::read_to_string(entry.path().join("stat")).ok()?;
                let (prefix, rest) = text.rsplit_once(')')?;
                let name = prefix.split_once('(')?.1.to_owned();
                let fields: Vec<_> = rest.split_whitespace().collect();
                let number = |i: usize| fields.get(i)?.parse::<u64>().ok();
                Some((
                    (tid, number(19)?),
                    name,
                    number(11)?.checked_add(number(12)?)?,
                ))
            })();
            if let Some((key, name, ticks)) = parsed {
                // New threads start at zero; initial threads get a baseline.
                let previous = self.baseline.insert(key, ticks);
                let delta = previous.map_or_else(
                    || if self.reads == 1 { 0 } else { ticks },
                    |old| ticks.saturating_sub(old),
                );
                let entry = self.totals.entry(key).or_insert((name, 0));
                entry.1 += delta;
            } else {
                self.errors += 1;
            }
        }
    }

    fn report(&self, hz: Option<f64>, seconds: f64) -> Value {
        let mut threads: Vec<_> = self.totals.iter().collect();
        threads.sort_by_key(|(_, (_, ticks))| std::cmp::Reverse(*ticks));
        json!({
            "successful_scans": self.reads, "read_errors": self.errors,
            "observed_threads": threads.len(),
            "top_threads": threads.into_iter().take(32).map(|((tid, start), (name, ticks))| json!({
                "tid": tid, "start_ticks": start, "name": name,
                "cpu_percent_one_core": hz.map(|hz| *ticks as f64 / hz / seconds * 100.0),
            })).collect::<Vec<_>>(),
            "note": "top 32 by observed CPU; exited threads may lose CPU since last sample; threads between scans can be missed",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_network_columns_separate_packets_errors_and_drops() {
        let data = "Inter-| Receive | Transmit\n lo: 1000 10 2 3 0 0 0 0 2000 20 4 5 0 0 0 0\n";
        assert_eq!(parse_network(data, "lo"), Some([1000, 10, 3, 2000, 20, 5]));
        assert_eq!(parse_network(data, "eth0"), None);
        assert_eq!(parse_network("lo: 1000 10", "lo"), None);
    }

    #[test]
    fn udp_headers_determine_counter_names_and_reject_incomplete_rows() {
        let data = "Ip: InReceives\nIp: 123\nUdp: OutDatagrams RcvbufErrors InErrors\nUdp: 90 4 6\nUdpLite: InDatagrams\nUdpLite: 0\n";
        let counters = parse_udp_counters(data).unwrap();
        assert_eq!(counters["OutDatagrams"], 90);
        assert_eq!(counters["RcvbufErrors"], 4);
        assert_eq!(counters["InErrors"], 6);
        for malformed in [
            "Udp: A B\nUdp: 1",
            "Udp: A\nUdp: 1 2",
            "Udp: A\nUdp: invalid",
            "Udp:\nUdp:",
        ] {
            assert!(parse_udp_counters(malformed).is_none());
        }
    }

    fn snapshot(user_ticks: u64, system_ticks: u64, identity: u64) -> Process {
        Process {
            user_ticks,
            system_ticks,
            identity,
            rss_bytes: None,
        }
    }

    #[test]
    fn process_cpu_splits_user_system_and_rejects_reused_pid() {
        let report = process_report(
            1,
            Some(snapshot(100, 50, 7)),
            Some(snapshot(400, 150, 7)),
            None,
            Some(100.0),
            2.0,
        );
        assert_eq!(report["user_cpu_percent_one_core"], 150.0);
        assert_eq!(report["system_cpu_percent_one_core"], 50.0);
        assert_eq!(report["cpu_percent_one_core"], 200.0);
        for (end, elapsed) in [
            (snapshot(400, 150, 8), 2.0),
            (snapshot(90, 150, 7), 2.0),
            (snapshot(400, 150, 7), 0.0),
        ] {
            let report = process_report(
                1,
                Some(snapshot(100, 50, 7)),
                Some(end),
                None,
                Some(100.0),
                elapsed,
            );
            assert!(report["cpu_percent_one_core"].is_null());
        }
    }
}
