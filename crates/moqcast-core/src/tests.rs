use super::*;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct SharedRateFixture {
    name: String,
    observations: Vec<SharedRateObservation>,
    expected: Vec<SharedRateExpected>,
}

#[derive(Debug, Deserialize)]
struct SharedRateObservation {
    now_ms: u64,
    current_bitrate_bps: u32,
    pending_objects: usize,
    write_p95_ms: u64,
    oldest_object_age_ms: u64,
    #[serde(default)]
    transport: SharedRateTransport,
}

#[derive(Debug, Default, Deserialize)]
struct SharedRateTransport {
    packet_loss_per_mille: Option<u16>,
    queue_delay_ms: Option<u64>,
    pto_count: Option<u32>,
    estimated_send_rate_kbps: Option<u32>,
    acknowledged_goodput_kbps: Option<u32>,
    at_send_capacity: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct SharedRateExpected {
    state: String,
    target_bitrate_bps: u32,
    source: String,
    confidence: String,
}

#[test]
fn default_congestion_policy_keeps_its_flat_wire_contract() {
    let expected = MediaCongestionPolicy::default();
    let encoded = serde_json::to_value(expected).expect("serialize default congestion policy");

    assert_eq!(
        encoded,
        serde_json::json!({
            "write_sample_window": 64,
            "max_pending_objects": 8,
            "guarded_write_p95_ms": 60,
            "congested_write_p95_ms": 120,
            "severe_write_p95_ms": 250,
            "guarded_rtt_ms": 250,
            "congested_rtt_ms": 500,
            "severe_rtt_ms": 1_000,
            "guarded_loss_per_mille": 10,
            "congested_loss_per_mille": 30,
            "severe_loss_per_mille": 100,
            "severe_pto_count": 3,
            "guarded_queue_delay_ms": 50,
            "congested_queue_delay_ms": 100,
            "severe_queue_delay_ms": 200,
            "rate_congested_pto_count": 1,
            "rate_severe_pto_count": 2,
            "send_rate_safety_margin_per_mille": 800,
            "guarded_pending_objects": 4,
            "congested_pending_objects": 6,
            "severe_pending_objects": 8,
            "guarded_pending_limit": 6,
            "congested_pending_limit": 4,
            "severe_pending_limit": 1,
            "guarded_object_age_ms": 300,
            "congested_object_age_ms": 600,
            "severe_object_age_ms": 1_000,
            "normal_delta_max_age_ms": 250,
            "guarded_delta_max_age_ms": 180,
            "congested_delta_max_age_ms": 120,
            "severe_delta_max_age_ms": 80,
            "guarded_video_profile_downshift_steps": 1,
            "congested_video_profile_downshift_steps": 2,
            "severe_video_profile_downshift_steps": 3,
            "guarded_video_fps_scale_per_mille": 1_000,
            "congested_video_fps_scale_per_mille": 800,
            "severe_video_fps_scale_per_mille": 500,
            "guarded_video_bitrate_scale_per_mille": 800,
            "congested_video_bitrate_scale_per_mille": 600,
            "severe_video_bitrate_scale_per_mille": 400,
            "promote_hold_ms": 500,
            "recovery_hold_ms": 15_000,
            "profile_min_switch_interval_ms": 1_000,
            "profile_downgrade_hold_ms": 500,
            "profile_upgrade_hold_ms": 45_000,
        })
    );
    assert_eq!(
        serde_json::from_value::<MediaCongestionPolicy>(encoded)
            .expect("deserialize flat congestion policy"),
        expected
    );
}

#[test]
fn shared_media_rate_fixtures_match_native_controller() {
    let fixtures: Vec<SharedRateFixture> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/media-rate-controller.json"
    ))
    .expect("parse shared media rate fixtures");
    for fixture in fixtures {
        let mut controller =
            MediaRateController::new(MediaRatePolicy::default(), MediaCongestionPolicy::default());
        assert_eq!(
            fixture.observations.len(),
            fixture.expected.len(),
            "{}",
            fixture.name
        );
        for (observation, expected) in fixture.observations.iter().zip(&fixture.expected) {
            let estimate = controller.observe(MediaRateObservation {
                now_ms: observation.now_ms,
                current_bitrate_bps: observation.current_bitrate_bps,
                congestion: MediaCongestionSignals {
                    write_p95_ms: observation.write_p95_ms,
                    pending_objects: observation.pending_objects,
                    oldest_object_age_ms: observation.oldest_object_age_ms,
                },
                transport: MediaRateTransportSignals {
                    packet_loss_per_mille: observation.transport.packet_loss_per_mille,
                    queue_delay_ms: observation.transport.queue_delay_ms,
                    pto_count: observation.transport.pto_count,
                    estimated_send_rate_kbps: observation.transport.estimated_send_rate_kbps,
                    acknowledged_goodput_kbps: observation.transport.acknowledged_goodput_kbps,
                    at_send_capacity: observation.transport.at_send_capacity,
                    ..MediaRateTransportSignals::default()
                },
            });
            assert_eq!(estimate.state.as_str(), expected.state, "{}", fixture.name);
            assert_eq!(
                estimate.target_bitrate_bps, expected.target_bitrate_bps,
                "{}",
                fixture.name
            );
            assert_eq!(
                estimate.source.as_str(),
                expected.source,
                "{}",
                fixture.name
            );
            assert_eq!(
                estimate.confidence.as_str(),
                expected.confidence,
                "{}",
                fixture.name
            );
        }
    }
}

#[test]
fn selected_capabilities_enforce_video_profile_ceiling() {
    let selected = SelectedCapabilities {
        transport: "webtransport".to_string(),
        moq_draft: MOQ_DRAFT_VERSION.to_string(),
        object_format: "opaque".to_string(),
        media_protocol: CURRENT_MEDIA_PROTOCOL,
        video_codec: Some("vp8".to_string()),
        audio_codec: Some("opus".to_string()),
        allowed_video_profiles: vec![VideoCodecCapability {
            codec: "VP8".to_string(),
            width: 1280,
            height: 720,
            fps: 24,
            bitrate_bps: 700_000,
        }],
    };

    assert!(selected.allows_video_profile(&VideoCodecCapability {
        codec: "vp8".to_string(),
        width: 1280,
        height: 720,
        fps: 24,
        bitrate_bps: 700_000,
    }));
    assert!(!selected.allows_video_profile(&VideoCodecCapability {
        codec: "vp8".to_string(),
        width: 1280,
        height: 720,
        fps: 30,
        bitrate_bps: 700_000,
    }));
}

fn token_claims(exp: u64) -> MediaTokenClaims {
    MediaTokenClaims {
        session_id: Uuid::new_v4(),
        role: SessionRole::Publisher,
        tenant_id: "demo".to_string(),
        room_id: "live_123".to_string(),
        publisher_id: "web_pub".to_string(),
        exp,
    }
}

#[test]
fn signed_media_token_verifies_only_with_its_secret() {
    let claims = token_claims(u64::MAX);
    let token = sign_media_token(&claims, "shared-secret").expect("sign token");

    assert_eq!(
        verify_media_token(&token, Some("shared-secret")).expect("verify token"),
        claims
    );
    assert_eq!(
        verify_media_token(&token, Some("wrong-secret")).expect_err("reject wrong secret"),
        MediaTokenError::InvalidSignature
    );
}

#[test]
fn signed_media_token_rejects_expired_claims() {
    let token = sign_media_token(&token_claims(0), "shared-secret").expect("sign token");
    assert_eq!(
        verify_media_token(&token, Some("shared-secret")).expect_err("reject expiry"),
        MediaTokenError::Expired
    );
}

#[test]
fn media_tokens_reject_namespace_delimiters() {
    let mut claims = token_claims(u64::MAX);
    claims.room_id = "room/other".to_string();
    let token = sign_media_token(&claims, "shared-secret").expect("sign token");
    assert_eq!(
        verify_media_token(&token, Some("shared-secret")).expect_err("reject ambiguous namespace"),
        MediaTokenError::Invalid
    );

    let token = format!(
        "mcdev.role=publisher;tenant=demo;room=room/other;publisher=web_pub;session={}",
        Uuid::new_v4()
    );
    assert_eq!(
        verify_media_token(&token, None).expect_err("reject ambiguous dev token"),
        MediaTokenError::Invalid
    );
}

#[test]
fn object_priority_selects_the_documented_delivery_policy() {
    assert_eq!(
        ObjectPriority::VideoDelta.delivery(),
        ObjectDelivery::ReliableStream
    );
    assert_eq!(
        ObjectPriority::VideoKeyframe.delivery(),
        ObjectDelivery::ReliableStream
    );
    assert_eq!(
        ObjectPriority::Audio.delivery(),
        ObjectDelivery::ReliableStream
    );
}

#[test]
fn current_media_protocol_exposes_its_capability_name() {
    assert_eq!(CURRENT_MEDIA_PROTOCOL, MediaProtocolVersion::Moqt);
    assert_eq!(
        CURRENT_MEDIA_PROTOCOL.capability(),
        CURRENT_MEDIA_PROTOCOL_CAPABILITY
    );
}

#[test]
fn namespace_uses_the_fixed_structured_shape() {
    let namespace = Namespace {
        tenant_id: "demo".to_string(),
        room_id: RoomId("live_123".to_string()),
        publisher_id: UserId("web_pub".to_string()),
    };
    assert_eq!(
        namespace.as_moq_path(),
        "tenant/demo/room/live_123/publisher/web_pub"
    );
}

#[test]
fn development_mode_accepts_only_explicit_dev_tokens() {
    let namespace = Namespace {
        tenant_id: "demo".to_string(),
        room_id: RoomId("live_123".to_string()),
        publisher_id: UserId("web_pub".to_string()),
    };
    let token = dev_media_token(Uuid::new_v4(), SessionRole::Subscriber, &namespace);
    assert!(verify_media_token(&token, None).is_ok());
    assert_eq!(
        verify_media_token("mct1.unsigned.signature", None)
            .expect_err("reject unsigned production token"),
        MediaTokenError::Invalid
    );
}

#[test]
fn congestion_policy_prioritizes_latency_over_video_delta_delivery() {
    let policy = MediaCongestionPolicy::default();
    let normal = policy.decide(MediaCongestionSignals {
        write_p95_ms: 0,
        pending_objects: 0,
        oldest_object_age_ms: 0,
    });
    assert_eq!(normal.state, MediaCongestionState::Normal);
    assert_eq!(normal.video_delta_max_age_ms, Some(250));

    let severe = policy.decide(MediaCongestionSignals {
        write_p95_ms: 0,
        pending_objects: 8,
        oldest_object_age_ms: 0,
    });
    assert_eq!(severe.state, MediaCongestionState::Severe);
    assert_eq!(severe.pending_limit, 1);
    assert_eq!(severe.video_delta_max_age_ms, Some(80));
    assert_eq!(severe.video_profile_downshift_steps, 3);
}

#[test]
fn congestion_policy_uses_transport_pressure_before_queue_growth() {
    let policy = MediaCongestionPolicy::default();
    let decision = policy.decide_with_transport(
        MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        MediaTransportSignals {
            smoothed_rtt_ms: Some(600),
            queue_delay_ms: Some(150),
            packet_loss_per_mille: Some(0),
            estimated_send_rate_kbps: Some(300),
            pto_count: 0,
        },
    );
    assert_eq!(decision.state, MediaCongestionState::Congested);

    let severe = policy.decide_with_transport(
        MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        MediaTransportSignals {
            pto_count: policy.thresholds.severe_pto_count,
            ..MediaTransportSignals::default()
        },
    );
    assert_eq!(severe.state, MediaCongestionState::Severe);
}

#[test]
fn congestion_tracker_applies_shared_promotion_and_recovery_holds() {
    let mut policy = MediaCongestionPolicy::default();
    policy.timing.promote_hold_ms = 100;
    policy.timing.recovery_hold_ms = 200;
    let congested_signals = MediaCongestionSignals {
        write_p95_ms: policy.thresholds.congested_write_p95_ms,
        pending_objects: 0,
        oldest_object_age_ms: 0,
    };
    let healthy_signals = MediaCongestionSignals {
        write_p95_ms: 0,
        pending_objects: 0,
        oldest_object_age_ms: 0,
    };
    let mut tracker = MediaCongestionTracker::new(0);

    let first = tracker.observe(
        &policy,
        0,
        congested_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(first.desired_state, MediaCongestionState::Congested);
    assert_eq!(first.decision.state, MediaCongestionState::Normal);
    assert!(!first.changed);

    let promoted = tracker.observe(
        &policy,
        100,
        congested_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(promoted.decision.state, MediaCongestionState::Congested);
    assert!(promoted.changed);

    let recovery_started = tracker.observe(
        &policy,
        100,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(
        recovery_started.decision.state,
        MediaCongestionState::Congested
    );

    let recovering = tracker.observe(
        &policy,
        299,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(recovering.decision.state, MediaCongestionState::Congested);
    assert!(!recovering.changed);

    let recovered = tracker.observe(
        &policy,
        300,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(recovered.decision.state, MediaCongestionState::Normal);
    assert!(recovered.changed);
}

#[test]
fn congestion_tracker_immediate_promotion_skips_hold_but_never_lowers() {
    let mut policy = MediaCongestionPolicy::default();
    policy.timing.recovery_hold_ms = 200;
    let healthy_signals = MediaCongestionSignals {
        write_p95_ms: 0,
        pending_objects: 0,
        oldest_object_age_ms: 0,
    };
    let mut tracker = MediaCongestionTracker::new(0);

    let promoted = tracker.promote_immediately(&policy, 10, MediaCongestionState::Severe);
    assert!(promoted.changed);
    assert_eq!(promoted.decision.state, MediaCongestionState::Severe);

    let lower = tracker.promote_immediately(&policy, 20, MediaCongestionState::Guarded);
    assert!(!lower.changed);
    assert_eq!(lower.decision.state, MediaCongestionState::Severe);

    // Recovery after an immediate promotion still uses the normal hold.
    tracker.observe(
        &policy,
        20,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    let held = tracker.observe(
        &policy,
        219,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(held.decision.state, MediaCongestionState::Severe);
    let recovered = tracker.observe(
        &policy,
        220,
        healthy_signals,
        MediaTransportSignals::default(),
    );
    assert_eq!(recovered.decision.state, MediaCongestionState::Normal);
}

#[test]
fn media_rate_controller_uses_capacity_only_when_the_sender_is_limited() {
    let mut controller =
        MediaRateController::new(MediaRatePolicy::default(), MediaCongestionPolicy::default());
    let application_limited = controller.observe(MediaRateObservation {
        now_ms: 1_000,
        current_bitrate_bps: 1_000_000,
        congestion: MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        transport: MediaRateTransportSignals {
            acknowledged_goodput_kbps: Some(120),
            at_send_capacity: Some(false),
            ..MediaRateTransportSignals::default()
        },
    });
    assert_eq!(application_limited.target_bitrate_bps, 1_000_000);
    assert_eq!(application_limited.source, MediaRateSource::CurrentBitrate);
    assert_eq!(application_limited.confidence, MediaRateConfidence::Low);

    let relay_capacity = controller.observe(MediaRateObservation {
        now_ms: 2_000,
        current_bitrate_bps: 1_000_000,
        congestion: MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        transport: MediaRateTransportSignals {
            estimated_send_rate_kbps: Some(650),
            at_send_capacity: Some(true),
            measurement_source: Some(MediaRateMeasurementSource::RelayIngress),
            ..MediaRateTransportSignals::default()
        },
    });
    assert_eq!(relay_capacity.target_bitrate_bps, 456_000);
    assert_eq!(relay_capacity.capacity_bps, Some(650_000));
    assert_eq!(relay_capacity.source, MediaRateSource::RelayIngressGoodput);
    assert_eq!(relay_capacity.confidence, MediaRateConfidence::Medium);
}

#[test]
fn media_rate_controller_uses_goodput_during_visible_pressure_and_expires_capacity() {
    let policy = MediaRatePolicy {
        healthy_samples_before_increase: 1,
        capacity_validity_ms: 1_000,
        ..MediaRatePolicy::default()
    };
    let mut controller = MediaRateController::new(policy, MediaCongestionPolicy::default());
    let congested = controller.observe(MediaRateObservation {
        now_ms: 1_000,
        current_bitrate_bps: 1_000_000,
        congestion: MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        transport: MediaRateTransportSignals {
            packet_loss_per_mille: Some(40),
            queue_delay_ms: Some(120),
            acknowledged_goodput_kbps: Some(500),
            at_send_capacity: Some(false),
            ..MediaRateTransportSignals::default()
        },
    });
    assert_eq!(congested.state, MediaCongestionState::Congested);
    assert_eq!(congested.target_bitrate_bps, 336_000);
    assert_eq!(congested.source, MediaRateSource::AcknowledgedGoodput);

    let expired = controller.observe(MediaRateObservation {
        now_ms: 2_000,
        current_bitrate_bps: 400_000,
        congestion: MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        transport: MediaRateTransportSignals::default(),
    });
    assert_eq!(expired.capacity_bps, None);
    assert_eq!(expired.target_bitrate_bps, 432_000);
    assert!(expired
        .reasons
        .iter()
        .any(|reason| reason == "capacity_estimate_expired"));
}

#[test]
fn stable_high_rtt_does_not_reduce_media_quality() {
    let decision = MediaCongestionPolicy::default().decide_with_transport(
        MediaCongestionSignals {
            write_p95_ms: 0,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
        MediaTransportSignals {
            smoothed_rtt_ms: Some(1_500),
            queue_delay_ms: Some(0),
            ..Default::default()
        },
    );
    assert_eq!(decision.state, MediaCongestionState::Normal);
}
