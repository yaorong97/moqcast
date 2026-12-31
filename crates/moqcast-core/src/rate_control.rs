use crate::{MediaCongestionPolicy, MediaCongestionSignals, MediaCongestionState};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// How a media rate controller should be consumed by a platform shell.
///
/// `Shadow` produces a complete estimate without changing an encoder. This is
/// the default while a platform validates its transport metrics under netem.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateControlMode {
    Off,
    #[default]
    Shadow,
    Enforced,
}

impl MediaRateControlMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::Enforced => "enforced",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateConfidence {
    Low,
    Medium,
    High,
}

impl MediaRateConfidence {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateSource {
    QuicEstimate,
    AcknowledgedGoodput,
    RelayIngressGoodput,
    CurrentBitrate,
}

impl MediaRateSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QuicEstimate => "quic_estimate",
            Self::AcknowledgedGoodput => "acknowledged_goodput",
            Self::RelayIngressGoodput => "relay_ingress_goodput",
            Self::CurrentBitrate => "current_bitrate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MediaRateMeasurementSource {
    Quic,
    RelayIngress,
}

/// Platform-provided transport metrics for the shared media rate controller.
///
/// Every field is optional because WebTransport, Quinn and mobile transport
/// implementations expose different subsets. A missing metric is not a zero
/// metric and must never be fabricated by an adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MediaRateTransportSignals {
    pub packet_loss_per_mille: Option<u16>,
    pub queue_delay_ms: Option<u64>,
    pub pto_count: Option<u32>,
    pub congestion_window_bytes: Option<u64>,
    pub congestion_events: Option<u64>,
    pub estimated_send_rate_kbps: Option<u32>,
    pub acknowledged_goodput_kbps: Option<u32>,
    pub at_send_capacity: Option<bool>,
    pub measurement_source: Option<MediaRateMeasurementSource>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaRateObservation {
    pub now_ms: u64,
    pub current_bitrate_bps: u32,
    pub congestion: MediaCongestionSignals,
    pub transport: MediaRateTransportSignals,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MediaRatePolicy {
    pub min_bitrate_bps: u32,
    pub max_bitrate_bps: u32,
    pub transport_reserve_bps: u32,
    pub capacity_safety_margin: f64,
    pub ewma_alpha: f64,
    pub guarded_decrease_factor: f64,
    pub congested_decrease_factor: f64,
    pub severe_decrease_factor: f64,
    pub healthy_samples_before_increase: u32,
    pub increase_factor: f64,
    pub capacity_validity_ms: u64,
    pub guarded_queue_delay_ms: u64,
    pub congested_queue_delay_ms: u64,
    pub severe_queue_delay_ms: u64,
    pub congested_pto_count: u32,
    pub severe_pto_count: u32,
}

impl Default for MediaRatePolicy {
    fn default() -> Self {
        Self {
            min_bitrate_bps: 300_000,
            max_bitrate_bps: 1_200_000,
            transport_reserve_bps: 64_000,
            capacity_safety_margin: 0.8,
            ewma_alpha: 0.35,
            guarded_decrease_factor: 0.9,
            congested_decrease_factor: 0.78,
            severe_decrease_factor: 0.62,
            healthy_samples_before_increase: 10,
            increase_factor: 1.08,
            capacity_validity_ms: 10_000,
            guarded_queue_delay_ms: 50,
            congested_queue_delay_ms: 100,
            severe_queue_delay_ms: 200,
            congested_pto_count: 1,
            severe_pto_count: 2,
        }
    }
}

impl MediaRatePolicy {
    pub fn from_congestion_policy(congestion_policy: MediaCongestionPolicy) -> Self {
        Self {
            guarded_queue_delay_ms: congestion_policy.thresholds.guarded_queue_delay_ms,
            congested_queue_delay_ms: congestion_policy.thresholds.congested_queue_delay_ms,
            severe_queue_delay_ms: congestion_policy.thresholds.severe_queue_delay_ms,
            congested_pto_count: congestion_policy.thresholds.rate_congested_pto_count,
            severe_pto_count: congestion_policy.thresholds.rate_severe_pto_count,
            ..Self::default()
        }
    }

    /// Uses the shared defaults while respecting a platform encoder's nominal
    /// ceiling. Native shells currently have one active encoder profile, so
    /// they must not probe above its configured bitrate.
    pub fn for_nominal_bitrate(max_bitrate_bps: u32) -> Self {
        let mut policy = Self::default();
        policy.max_bitrate_bps = max_bitrate_bps.max(1);
        policy.min_bitrate_bps = policy.min_bitrate_bps.min(policy.max_bitrate_bps);
        policy
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaRateEstimate {
    pub observed_at_ms: u64,
    pub target_bitrate_bps: u32,
    pub capacity_bps: Option<u32>,
    pub state: MediaCongestionState,
    pub confidence: MediaRateConfidence,
    pub source: MediaRateSource,
    pub reasons: Vec<String>,
}

/// Stateful, media-aware bitrate estimator shared by native SDK consumers.
/// It is deliberately separate from QUIC congestion control: it only outputs
/// an encoder target and never modifies QUIC's cwnd, pacing or loss recovery.
#[derive(Debug, Clone)]
pub struct MediaRateController {
    policy: MediaRatePolicy,
    congestion_policy: MediaCongestionPolicy,
    smoothed_capacity_bps: Option<f64>,
    capacity_observed_at_ms: Option<u64>,
    recovering_from_capacity: bool,
    target_bitrate_bps: Option<u32>,
    healthy_samples: u32,
}

impl MediaRateController {
    pub fn new(policy: MediaRatePolicy, congestion_policy: MediaCongestionPolicy) -> Self {
        let mut policy = policy;
        policy.guarded_queue_delay_ms = congestion_policy.thresholds.guarded_queue_delay_ms;
        policy.congested_queue_delay_ms = congestion_policy.thresholds.congested_queue_delay_ms;
        policy.severe_queue_delay_ms = congestion_policy.thresholds.severe_queue_delay_ms;
        policy.congested_pto_count = congestion_policy.thresholds.rate_congested_pto_count;
        policy.severe_pto_count = congestion_policy.thresholds.rate_severe_pto_count;
        Self {
            policy,
            congestion_policy,
            smoothed_capacity_bps: None,
            capacity_observed_at_ms: None,
            recovering_from_capacity: false,
            target_bitrate_bps: None,
            healthy_samples: 0,
        }
    }

    pub fn reset(&mut self) {
        self.smoothed_capacity_bps = None;
        self.capacity_observed_at_ms = None;
        self.recovering_from_capacity = false;
        self.target_bitrate_bps = None;
        self.healthy_samples = 0;
    }

    /// Allow healthy probes after a profile limit (e.g. remote advice) reduced
    /// the encoder rate without a local capacity or pressure sample.
    pub fn note_profile_downshift(&mut self) {
        self.recovering_from_capacity = true;
    }

    pub fn policy(&self) -> MediaRatePolicy {
        self.policy
    }

    pub fn observe(&mut self, observation: MediaRateObservation) -> MediaRateEstimate {
        let (state, mut reasons) = self.classify_pressure(observation);
        let transport = observation.transport;
        let mut capacity_bps = None;
        let mut confidence = MediaRateConfidence::Low;
        let mut source = MediaRateSource::CurrentBitrate;

        if transport.at_send_capacity == Some(true)
            && transport.estimated_send_rate_kbps.unwrap_or_default() > 0
        {
            capacity_bps = transport
                .estimated_send_rate_kbps
                .map(|value| value as f64 * 1_000.0);
            if transport.measurement_source == Some(MediaRateMeasurementSource::RelayIngress) {
                confidence = MediaRateConfidence::Medium;
                source = MediaRateSource::RelayIngressGoodput;
            } else {
                confidence = MediaRateConfidence::High;
                source = MediaRateSource::QuicEstimate;
            }
        } else if state != MediaCongestionState::Normal
            && transport.acknowledged_goodput_kbps.unwrap_or_default() > 0
        {
            capacity_bps = transport
                .acknowledged_goodput_kbps
                .map(|value| value as f64 * 1_000.0);
            confidence = MediaRateConfidence::Medium;
            source =
                if transport.measurement_source == Some(MediaRateMeasurementSource::RelayIngress) {
                    MediaRateSource::RelayIngressGoodput
                } else {
                    MediaRateSource::AcknowledgedGoodput
                };
        }

        if let Some(capacity_bps) = capacity_bps {
            self.capacity_observed_at_ms = Some(observation.now_ms);
            self.recovering_from_capacity = true;
            self.smoothed_capacity_bps = Some(match self.smoothed_capacity_bps {
                None => capacity_bps,
                Some(previous) if capacity_bps < previous => capacity_bps,
                Some(previous) => {
                    self.policy.ewma_alpha * capacity_bps
                        + (1.0 - self.policy.ewma_alpha) * previous
                }
            });
        } else if self.capacity_observed_at_ms.is_some_and(|observed_at| {
            observation.now_ms.saturating_sub(observed_at) >= self.policy.capacity_validity_ms
        }) {
            self.smoothed_capacity_bps = None;
            self.capacity_observed_at_ms = None;
            reasons.push("capacity_estimate_expired".to_string());
        }

        let capacity_budget = self.smoothed_capacity_bps.map(|capacity| {
            ((capacity * self.policy.capacity_safety_margin
                - self.policy.transport_reserve_bps as f64)
                .max(self.policy.min_bitrate_bps as f64)) as u32
        });
        let mut target = self
            .target_bitrate_bps
            .unwrap_or(observation.current_bitrate_bps) as f64;

        if state != MediaCongestionState::Normal {
            self.recovering_from_capacity = true;
            self.healthy_samples = 0;
            let decrease_factor = match state {
                MediaCongestionState::Guarded => self.policy.guarded_decrease_factor,
                MediaCongestionState::Congested => self.policy.congested_decrease_factor,
                MediaCongestionState::Severe => self.policy.severe_decrease_factor,
                MediaCongestionState::Normal => unreachable!("handled above"),
            };
            target = target.min(observation.current_bitrate_bps as f64 * decrease_factor);
            if let Some(budget) = capacity_budget {
                target = target.min(budget as f64);
            }
        } else {
            self.healthy_samples = self.healthy_samples.saturating_add(1);
            if let Some(budget) =
                capacity_budget.filter(|&budget| observation.current_bitrate_bps > budget)
            {
                target = f64::from(budget);
                reasons.push("quic_capacity_below_current_profile".to_string());
            } else if self.healthy_samples >= self.policy.healthy_samples_before_increase {
                let probe = target.max(observation.current_bitrate_bps as f64)
                    * self.policy.increase_factor;
                target = capacity_budget.map_or_else(
                    || {
                        if self.recovering_from_capacity {
                            probe
                        } else {
                            observation.current_bitrate_bps as f64
                        }
                    },
                    |budget| probe.min(budget as f64),
                );
                self.healthy_samples = 0;
                if target > observation.current_bitrate_bps as f64 {
                    reasons.push("healthy_capacity_probe".to_string());
                }
            } else {
                target = target.max(observation.current_bitrate_bps as f64);
            }
        }

        let target_bitrate_bps = target.round().clamp(
            self.policy.min_bitrate_bps as f64,
            self.policy.max_bitrate_bps as f64,
        ) as u32;
        if self.recovering_from_capacity
            && target_bitrate_bps >= self.policy.max_bitrate_bps
            && observation.current_bitrate_bps >= self.policy.max_bitrate_bps
        {
            self.recovering_from_capacity = false;
        }
        self.target_bitrate_bps = Some(target_bitrate_bps);

        MediaRateEstimate {
            observed_at_ms: observation.now_ms,
            target_bitrate_bps,
            capacity_bps: self.smoothed_capacity_bps.map(|value| value.round() as u32),
            state,
            confidence,
            source,
            reasons: if reasons.is_empty() {
                vec!["no_congestion_signal".to_string()]
            } else {
                reasons
            },
        }
    }

    fn classify_pressure(
        &self,
        observation: MediaRateObservation,
    ) -> (MediaCongestionState, Vec<String>) {
        let mut state = MediaCongestionState::Normal;
        let mut reasons = Vec::new();
        let mut promote = |next: MediaCongestionState, reason: String| {
            if next.rank() > state.rank() {
                state = next;
            }
            reasons.push(reason);
        };
        let thresholds = self.congestion_policy.thresholds;
        let transport = observation.transport;
        if let Some(loss) = transport.packet_loss_per_mille {
            if loss >= thresholds.severe_loss_per_mille {
                promote(MediaCongestionState::Severe, format!("loss={loss}permille"));
            } else if loss >= thresholds.congested_loss_per_mille {
                promote(
                    MediaCongestionState::Congested,
                    format!("loss={loss}permille"),
                );
            } else if loss >= thresholds.guarded_loss_per_mille {
                promote(
                    MediaCongestionState::Guarded,
                    format!("loss={loss}permille"),
                );
            }
        }
        if let Some(delay) = transport.queue_delay_ms {
            if delay >= self.policy.severe_queue_delay_ms {
                promote(
                    MediaCongestionState::Severe,
                    format!("queue_delay={delay}ms"),
                );
            } else if delay >= self.policy.congested_queue_delay_ms {
                promote(
                    MediaCongestionState::Congested,
                    format!("queue_delay={delay}ms"),
                );
            } else if delay >= self.policy.guarded_queue_delay_ms {
                promote(
                    MediaCongestionState::Guarded,
                    format!("queue_delay={delay}ms"),
                );
            }
        }
        if let Some(pto_count) = transport.pto_count {
            if pto_count >= self.policy.severe_pto_count {
                promote(MediaCongestionState::Severe, format!("pto={pto_count}"));
            } else if pto_count >= self.policy.congested_pto_count {
                promote(MediaCongestionState::Congested, format!("pto={pto_count}"));
            }
        }
        let congestion = observation.congestion;
        if congestion.pending_objects >= thresholds.severe_pending_objects {
            promote(
                MediaCongestionState::Severe,
                format!("pending={}", congestion.pending_objects),
            );
        } else if congestion.pending_objects >= thresholds.congested_pending_objects {
            promote(
                MediaCongestionState::Congested,
                format!("pending={}", congestion.pending_objects),
            );
        } else if congestion.pending_objects >= thresholds.guarded_pending_objects {
            promote(
                MediaCongestionState::Guarded,
                format!("pending={}", congestion.pending_objects),
            );
        }
        if congestion.write_p95_ms >= thresholds.severe_write_p95_ms {
            promote(
                MediaCongestionState::Severe,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        } else if congestion.write_p95_ms >= thresholds.congested_write_p95_ms {
            promote(
                MediaCongestionState::Congested,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        } else if congestion.write_p95_ms >= thresholds.guarded_write_p95_ms {
            promote(
                MediaCongestionState::Guarded,
                format!("write_p95={}ms", congestion.write_p95_ms),
            );
        }
        if congestion.oldest_object_age_ms >= thresholds.severe_object_age_ms {
            promote(
                MediaCongestionState::Severe,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        } else if congestion.oldest_object_age_ms >= thresholds.congested_object_age_ms {
            promote(
                MediaCongestionState::Congested,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        } else if congestion.oldest_object_age_ms >= thresholds.guarded_object_age_ms {
            promote(
                MediaCongestionState::Guarded,
                format!("object_age={}ms", congestion.oldest_object_age_ms),
            );
        }
        (state, reasons)
    }
}
