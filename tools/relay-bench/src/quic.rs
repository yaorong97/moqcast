//! Connection counters from Quinn. Sampling adds one stats lock per connection per second.
use serde_json::{json, Value};
use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use wtransport::Connection;

#[derive(Clone, Default)]
struct Counters {
    tx_datagrams: u64,
    tx_bytes: u64,
    tx_ios: u64,
    rx_datagrams: u64,
    rx_bytes: u64,
    rx_ios: u64,
    sent_packets: u64,
    lost_packets: u64,
    lost_bytes: u64,
    congestion_events: u64,
    tx_data_blocked: u64,
    tx_stream_data_blocked: u64,
    rx_data_blocked: u64,
    rx_stream_data_blocked: u64,
    tx_acks: u64,
    rx_acks: u64,
}
impl Counters {
    fn read(connection: &Connection) -> (Self, f64, u64, u16) {
        let s = connection.quic_connection().stats();
        (
            Self {
                tx_datagrams: s.udp_tx.datagrams,
                tx_bytes: s.udp_tx.bytes,
                tx_ios: s.udp_tx.ios,
                rx_datagrams: s.udp_rx.datagrams,
                rx_bytes: s.udp_rx.bytes,
                rx_ios: s.udp_rx.ios,
                sent_packets: s.path.sent_packets,
                lost_packets: s.path.lost_packets,
                lost_bytes: s.path.lost_bytes,
                congestion_events: s.path.congestion_events,
                tx_data_blocked: s.frame_tx.data_blocked,
                tx_stream_data_blocked: s.frame_tx.stream_data_blocked,
                rx_data_blocked: s.frame_rx.data_blocked,
                rx_stream_data_blocked: s.frame_rx.stream_data_blocked,
                tx_acks: s.frame_tx.acks,
                rx_acks: s.frame_rx.acks,
            },
            s.path.rtt.as_secs_f64() * 1000.0,
            s.path.cwnd,
            s.path.current_mtu,
        )
    }

    fn delta(&self, start: &Self) -> Self {
        macro_rules! subtract {
            ($($field:ident),*) => {
                Self {
                    $($field: self.$field.saturating_sub(start.$field)),*
                }
            };
        }
        subtract!(
            tx_datagrams,
            tx_bytes,
            tx_ios,
            rx_datagrams,
            rx_bytes,
            rx_ios,
            sent_packets,
            lost_packets,
            lost_bytes,
            congestion_events,
            tx_data_blocked,
            tx_stream_data_blocked,
            rx_data_blocked,
            rx_stream_data_blocked,
            tx_acks,
            rx_acks
        )
    }

    fn add(&mut self, other: &Self) {
        macro_rules! sum {
            ($($field:ident),*) => {
                $(self.$field = self.$field.saturating_add(other.$field);)*
            };
        }
        sum!(
            tx_datagrams,
            tx_bytes,
            tx_ios,
            rx_datagrams,
            rx_bytes,
            rx_ios,
            sent_packets,
            lost_packets,
            lost_bytes,
            congestion_events,
            tx_data_blocked,
            tx_stream_data_blocked,
            rx_data_blocked,
            rx_stream_data_blocked,
            tx_acks,
            rx_acks
        );
    }

    fn report(&self) -> Value {
        let ratio = |n: u64, d: u64| (d > 0).then(|| n as f64 / d as f64);
        json!({
            "udp_tx_datagrams": self.tx_datagrams, "udp_tx_bytes": self.tx_bytes,
            "udp_tx_quinn_io_operations": self.tx_ios,
            "udp_tx_datagrams_per_quinn_io": ratio(self.tx_datagrams, self.tx_ios),
            "udp_rx_datagrams": self.rx_datagrams, "udp_rx_bytes": self.rx_bytes,
            "udp_rx_quinn_io_operations": self.rx_ios,
            "udp_rx_datagrams_per_quinn_io": ratio(self.rx_datagrams, self.rx_ios),
            "sent_packets": self.sent_packets, "lost_packets": self.lost_packets,
            "lost_bytes": self.lost_bytes, "congestion_events": self.congestion_events,
            "tx_data_blocked_frames": self.tx_data_blocked,
            "tx_stream_data_blocked_frames": self.tx_stream_data_blocked,
            "rx_data_blocked_frames": self.rx_data_blocked,
            "rx_stream_data_blocked_frames": self.rx_stream_data_blocked,
            "tx_ack_frames": self.tx_acks, "rx_ack_frames": self.rx_acks,
        })
    }
}
struct Sample {
    label: String,
    connection: Connection,
    start: Counters,
    end: Counters,
    samples: u64,
    rtt_sum: f64,
    rtt_max: f64,
    rtt_end: f64,
    cwnd_min: u64,
    cwnd_max: u64,
    cwnd_end: u64,
    mtu_end: u16,
}
impl Sample {
    fn new(label: String, connection: Connection) -> Self {
        let (start, rtt, cwnd, mtu) = Counters::read(&connection);
        Self {
            label,
            connection,
            end: start.clone(),
            start,
            samples: 1,
            rtt_sum: rtt,
            rtt_max: rtt,
            rtt_end: rtt,
            cwnd_min: cwnd,
            cwnd_max: cwnd,
            cwnd_end: cwnd,
            mtu_end: mtu,
        }
    }

    fn sample(&mut self) {
        let (end, rtt, cwnd, mtu) = Counters::read(&self.connection);
        self.end = end;
        self.samples += 1;
        self.rtt_sum += rtt;
        self.rtt_max = self.rtt_max.max(rtt);
        self.rtt_end = rtt;
        self.cwnd_min = self.cwnd_min.min(cwnd);
        self.cwnd_max = self.cwnd_max.max(cwnd);
        self.cwnd_end = cwnd;
        self.mtu_end = mtu;
    }

    fn report(&self) -> Value {
        json!({ "label": self.label, "counters": self.end.delta(&self.start).report(),
            "samples": self.samples, "rtt_end_ms": self.rtt_end,
            "rtt_sampled_mean_ms": self.rtt_sum / self.samples as f64,
            "rtt_sampled_max_ms": self.rtt_max,
            "cwnd_min_bytes": self.cwnd_min, "cwnd_max_bytes": self.cwnd_max,
            "cwnd_end_bytes": self.cwnd_end, "mtu_end_bytes": self.mtu_end })
    }
}
pub struct QuicMonitor {
    stop: mpsc::Sender<()>,
    worker: thread::JoinHandle<Value>,
}
impl QuicMonitor {
    pub fn start(connections: Vec<(String, Connection)>) -> Self {
        let mut samples: Vec<_> = connections
            .into_iter()
            .map(|(label, c)| Sample::new(label, c))
            .collect();
        let (stop, receiver) = mpsc::channel();
        let started = Instant::now();
        let worker = thread::spawn(move || {
            loop {
                let stopped = !matches!(
                    receiver.recv_timeout(Duration::from_secs(1)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                );
                for sample in &mut samples {
                    sample.sample();
                }
                if stopped {
                    break;
                }
            }
            let mut subscriber_totals = Counters::default();
            for sample in samples
                .iter()
                .filter(|sample| sample.label.starts_with("subscriber/"))
            {
                subscriber_totals.add(&sample.end.delta(&sample.start));
            }
            json!({ "subscriber_counters_total": subscriber_totals.report(),
                "publisher": samples.iter().find(|sample| sample.label == "publisher").map(Sample::report),
                "window": "publishing_only", "sample_interval_ms": 1000,
                "elapsed_seconds": started.elapsed().as_secs_f64(),
                "connections": samples.iter().map(Sample::report).collect::<Vec<_>>(),
                "note": "local connection perspective; cwnd/loss describe local sending, rx blocked frames describe peer flow control; lost packets/bytes are not exact retransmission counts; Quinn I/O counts are not syscall counts or proof of GSO/GRO; zero blocked frames do not rule out backpressure" })
        });
        Self { stop, worker }
    }

    pub fn finish(self) -> Value {
        let _ = self.stop.send(());
        self.worker
            .join()
            .unwrap_or_else(|_| json!({"error": "QUIC monitor failed"}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_counters_exclude_handshake_and_keep_tx_rx_separate() {
        let baseline = Counters {
            tx_datagrams: 8,
            rx_datagrams: 10,
            rx_stream_data_blocked: 1,
            ..Counters::default()
        };
        let end = Counters {
            tx_datagrams: 12,
            rx_datagrams: 30,
            rx_stream_data_blocked: 3,
            tx_ios: 2,
            ..Counters::default()
        };
        let mut total = end.delta(&baseline);
        total.add(&Counters {
            rx_datagrams: 5,
            ..Counters::default()
        });
        let report = total.report();
        assert_eq!(report["udp_tx_datagrams"], 4);
        assert_eq!(report["udp_rx_datagrams"], 25);
        assert_eq!(report["rx_stream_data_blocked_frames"], 2);
        assert_eq!(report["tx_stream_data_blocked_frames"], 0);
        assert_eq!(report["udp_tx_datagrams_per_quinn_io"], 2.0);
        assert!(report["udp_rx_datagrams_per_quinn_io"].is_null());
    }
}
