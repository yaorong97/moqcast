use crate::media::packet_loss_per_mille;
use crate::session::ensure_supported_media_protocol;
use crate::signaling::SubscriberQoeReportEvent;
use crate::*;
use moqcast_core::{
    ClientCapabilities, CreateSessionResponse, MediaCongestionPolicy, MediaCongestionSignals,
    MediaCongestionState, Namespace, ObjectPriority, PayloadKind, RoomId, SessionRole, TrackName,
    UserId,
};
use std::time::Duration;

#[test]
fn native_packet_loss_signal_uses_sampling_delta() {
    assert_eq!(packet_loss_per_mille(None, 100, 20), None);
    assert_eq!(packet_loss_per_mille(Some((100, 20)), 200, 30), Some(100));
    assert_eq!(packet_loss_per_mille(Some((200, 30)), 200, 30), None);
}

#[test]
fn reconnect_policy_starts_with_web_interval_and_caps_growth() {
    let policy = NativeReconnectPolicy::default();
    assert_eq!(policy.delay_for_attempt(0), Duration::from_secs(1));
    assert_eq!(policy.delay_for_attempt(1), Duration::from_secs(2));
    assert_eq!(policy.delay_for_attempt(20), Duration::from_secs(10));
}

#[test]
fn jitter_buffer_reorders_and_skips_a_bounded_missing_sequence() {
    let mut buffer = NativeMediaJitterBuffer::new(2);
    let object = |sequence| {
        media_object(
            "camera/main/video",
            0,
            sequence,
            sequence,
            1,
            Some(1),
            ObjectPriority::VideoDelta,
            PayloadKind::EncodedVideoChunk,
            vec![],
        )
    };
    assert_eq!(buffer.push(object(10)).len(), 1);
    assert!(buffer.push(object(12)).is_empty());
    let ready = buffer.push(object(11));
    assert_eq!(
        ready
            .iter()
            .map(|object| object.header.sequence)
            .collect::<Vec<_>>(),
        vec![11, 12]
    );
    assert!(buffer.push(object(14)).is_empty());
    let ready = buffer.push(object(15));
    assert_eq!(ready[0].header.sequence, 14);
    assert_eq!(buffer.stats().dropped_gap_objects, 1);
}

#[test]
fn qoe_wire_event_has_required_signaling_identity() {
    let report = NativeSubscriberQoeReport {
        track: "camera/main/video".into(),
        receive_kbps: 12.5,
        decode_fps: 30.0,
        paint_fps: 30.0,
        ..Default::default()
    };
    let json = serde_json::to_value(SubscriberQoeReportEvent {
        event_type: "subscriber.qoe.report",
        session_id: "session",
        publisher_id: "publisher",
        report: &report,
    })
    .expect("serialize QoE report");
    assert_eq!(json["type"], "subscriber.qoe.report");
    assert_eq!(json["session_id"], "session");
    assert_eq!(json["publisher_id"], "publisher");
    assert_eq!(json["track"], "camera/main/video");
}

#[test]
fn parses_track_catalog_events_for_native_shells() {
    let event = parse_native_signaling_event(
            r#"{"type":"track.published","track":{"namespace":{"tenant_id":"demo","room_id":"room","publisher_id":"camera"},"track":"camera/main/video","kind":"video","codec":"vp8","width":1280,"height":720,"fps":30,"bitrate_bps":1000000}}"#,
        )
        .expect("parse event");
    let Some(NativeSignalingEvent::TrackPublished(track)) = event else {
        panic!("expected published track event");
    };
    assert_eq!(track.namespace.publisher_id.0, "camera");
    assert_eq!(track.track, "camera/main/video");
}
use moqcast_core::{CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT};

#[test]
fn subscriber_request_preserves_target_publisher() {
    let request = SessionRequest {
        role: SessionRole::Subscriber,
        tenant_id: "demo".to_string(),
        room_id: "room".to_string(),
        user_id: "viewer".to_string(),
        target_publisher_id: Some("camera-01".to_string()),
        capabilities: ClientCapabilities {
            transports: vec!["webtransport".to_string()],
            moq_draft: "draft-18".to_string(),
            object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
            media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
            video_codecs: Vec::new(),
            audio_codecs: Vec::new(),
            tracks: Vec::new(),
        },
    }
    .into_wire();
    assert_eq!(
        request.target_publisher_id,
        Some(UserId("camera-01".to_string()))
    );
}

#[test]
fn subscriber_session_config_builds_wire_request() {
    let config = NativeSubscriberSessionConfig {
        tenant_id: "demo".to_string(),
        room_id: "room".to_string(),
        user_id: "viewer".to_string(),
        publisher_id: "camera-01".to_string(),
        video_profiles: vec![NativeVideoProfile {
            track: "camera/main/video".to_string(),
            codec: "VP8".to_string(),
            width: 1280,
            height: 720,
            fps: 30,
            bitrate_bps: 1_000_000,
        }],
        audio_profiles: vec![NativeAudioProfile {
            track: "microphone/main/audio".to_string(),
            codec: "Opus".to_string(),
            sample_rate: 48_000,
            channels: 2,
            bitrate_bps: None,
        }],
    };

    let request = SessionRequest {
        role: SessionRole::Subscriber,
        tenant_id: config.tenant_id,
        room_id: config.room_id,
        user_id: config.user_id,
        target_publisher_id: Some(config.publisher_id),
        capabilities: native_client_capabilities(&config.video_profiles, &config.audio_profiles),
    }
    .into_wire();

    assert_eq!(
        request.target_publisher_id,
        Some(UserId("camera-01".into()))
    );
    assert_eq!(
        request.capabilities.tracks,
        vec![
            TrackName("camera/main/video".to_string()),
            TrackName("microphone/main/audio".to_string())
        ]
    );
    assert_eq!(request.capabilities.video_codecs[0].codec, "vp8");
    assert_eq!(request.capabilities.audio_codecs[0].codec, "opus");
}

#[test]
fn moqt_selection_is_accepted_before_connecting() {
    let session = CreateSessionResponse {
        schema_version: moqcast_core::PROTOCOL_SCHEMA_VERSION,
        session_id: "00000000-0000-0000-0000-000000000000"
            .parse()
            .expect("valid UUID"),
        endpoint: "https://relay.example.test/moq".to_string(),
        namespace: Namespace {
            tenant_id: "demo".to_string(),
            room_id: RoomId("room".to_string()),
            publisher_id: UserId("publisher".to_string()),
        },
        token: "mcdev.role=publisher;tenant=demo;room=room;publisher=publisher;session=x"
            .to_string(),
        signaling_ticket: "ticket".to_string(),
        media_certificate_hash: None,
        congestion_policy: MediaCongestionPolicy::default(),
        selected: moqcast_core::SelectedCapabilities {
            transport: "webtransport".to_string(),
            moq_draft: "draft-18".to_string(),
            object_format: ENCODED_FRAME_OBJECT_FORMAT.to_string(),
            media_protocol: moqcast_core::MediaProtocolVersion::Moqt,
            video_codec: None,
            audio_codec: None,
            allowed_video_profiles: Vec::new(),
        },
    };

    assert!(ensure_supported_media_protocol(&session).is_ok());
}

#[test]
fn native_capabilities_are_built_from_media_profiles() {
    let video = NativeVideoProfile {
        track: "camera/main/video".to_string(),
        codec: "VP8".to_string(),
        width: 1280,
        height: 720,
        fps: 30,
        bitrate_bps: 1_000_000,
    };
    let audio = NativeAudioProfile {
        track: "microphone/main/audio".to_string(),
        codec: "Opus".to_string(),
        sample_rate: 48_000,
        channels: 2,
        bitrate_bps: Some(48_000),
    };

    let capabilities = native_client_capabilities(&[video], &[audio]);

    assert_eq!(capabilities.moq_draft, moqcast_core::MOQ_DRAFT_VERSION);
    assert_eq!(
        capabilities.object_formats,
        vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()]
    );
    assert_eq!(capabilities.media_protocols, vec![CURRENT_MEDIA_PROTOCOL]);
    assert_eq!(capabilities.video_codecs[0].codec, "vp8");
    assert_eq!(capabilities.audio_codecs[0].codec, "opus");
    assert_eq!(
        capabilities.tracks,
        vec![
            TrackName("camera/main/video".to_string()),
            TrackName("microphone/main/audio".to_string())
        ]
    );
}

#[test]
fn track_catalog_entries_match_signaling_shape() {
    let namespace = Namespace {
        tenant_id: "demo".to_string(),
        room_id: RoomId("room".to_string()),
        publisher_id: UserId("publisher".to_string()),
    };
    let video = NativeVideoProfile {
        track: "camera/main/video".to_string(),
        codec: "h264".to_string(),
        width: 1920,
        height: 1080,
        fps: 30,
        bitrate_bps: 2_000_000,
    };
    let audio = NativeAudioProfile {
        track: "microphone/main/audio".to_string(),
        codec: "opus".to_string(),
        sample_rate: 48_000,
        channels: 2,
        bitrate_bps: Some(64_000),
    };

    let tracks = track_catalog_entries(&namespace, &[video], &[audio]);

    assert_eq!(tracks.len(), 2);
    assert_eq!(tracks[0].namespace, namespace);
    assert_eq!(tracks[0].kind, "video");
    assert_eq!(tracks[0].width, Some(1920));
    assert_eq!(tracks[1].kind, "audio");
    assert_eq!(tracks[1].bitrate_bps, Some(64_000));
}

#[test]
fn mca1_audio_payload_round_trips() {
    let payload = encode_mca1_audio_payload(
        &[1, 2, 3],
        AudioPayloadConfig {
            sample_rate: 48_000,
            channels: 2,
        },
    )
    .expect("valid MCA1 payload");

    assert_eq!(
        payload,
        vec![b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2, 3]
    );
    let decoded = decode_mca1_audio_payload(&payload).expect("decode MCA1");
    assert_eq!(
        decoded.config,
        AudioPayloadConfig {
            sample_rate: 48_000,
            channels: 2
        }
    );
    assert_eq!(decoded.packet, &[1, 2, 3]);
}

#[test]
fn native_sender_controller_defaults_video_delta_to_stream_first() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

    let decision = controller.decide(
        ObjectPriority::VideoDelta,
        PayloadKind::EncodedVideoChunk,
        400,
        1200,
    );

    assert!(!decision.prefer_datagram);
    assert!(!decision.fallback_to_stream);
}

#[test]
fn native_sender_controller_can_enable_datagram_first_for_video_delta() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig {
        video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
    });

    let decision = controller.decide(
        ObjectPriority::VideoDelta,
        PayloadKind::EncodedVideoChunk,
        400,
        1200,
    );

    assert!(decision.prefer_datagram);
    assert!(!decision.fallback_to_stream);
}

#[test]
fn native_sender_controller_falls_back_when_datagram_is_too_large() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig {
        video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
    });

    let decision = controller.decide(
        ObjectPriority::VideoDelta,
        PayloadKind::EncodedVideoChunk,
        2000,
        1200,
    );

    assert!(decision.prefer_datagram);
    assert!(decision.fallback_to_stream);
}

#[test]
fn native_sender_controller_prefers_datagram_for_audio_batches() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig::default());

    let decision = controller.decide(
        ObjectPriority::Audio,
        PayloadKind::EncodedAudioBatch,
        200,
        1200,
    );

    assert!(decision.prefer_datagram);
    assert!(!decision.fallback_to_stream);
}

#[test]
fn native_sender_controller_keeps_keyframes_on_stream() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig {
        video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
    });

    let decision = controller.decide(
        ObjectPriority::VideoKeyframe,
        PayloadKind::EncodedVideoChunk,
        400,
        1200,
    );

    assert!(!decision.prefer_datagram);
    assert!(!decision.fallback_to_stream);
}

#[test]
fn native_sender_controller_exposes_the_shared_congestion_policy_decision() {
    let controller = NativeSenderController::new(NativeSenderControllerConfig::default());
    let decision = controller.decide_with_congestion(
        ObjectPriority::VideoDelta,
        PayloadKind::EncodedVideoChunk,
        400,
        1200,
        MediaCongestionSignals {
            write_p95_ms: 140,
            pending_objects: 0,
            oldest_object_age_ms: 0,
        },
    );

    assert_eq!(decision.congestion.state, MediaCongestionState::Congested);
    assert_eq!(decision.congestion.video_delta_max_age_ms, Some(120));
}

#[test]
fn native_sender_controller_matches_web_datagram_priority_policy() {
    let stream_first = NativeSenderController::new(NativeSenderControllerConfig::default());
    let datagram_first = NativeSenderController::new(NativeSenderControllerConfig {
        video_delta_transport_mode: VideoDeltaTransportMode::DatagramFirst,
    });

    let audio = stream_first.decide(
        ObjectPriority::Audio,
        PayloadKind::EncodedAudioBatch,
        400,
        1_200,
    );
    let keyframe = datagram_first.decide(
        ObjectPriority::VideoKeyframe,
        PayloadKind::EncodedVideoChunk,
        400,
        1_200,
    );
    let delta = datagram_first.decide(
        ObjectPriority::VideoDelta,
        PayloadKind::EncodedVideoChunk,
        400,
        1_200,
    );

    assert!(audio.prefer_datagram);
    assert!(!keyframe.prefer_datagram);
    assert!(delta.prefer_datagram);
}

#[test]
fn parses_publisher_adaptation_request_control_event() {
    let event = parse_publisher_control_event(
            r#"{"type":"publisher.adaptation.request","publisher_id":"camera-01","track":"camera/main/video","target_state":"congested","source":"subscriber_qoe","reason":"subscriber_qoe_aggregate_congested","sample_count":3,"bad_sample_count":2,"severe_sample_count":0,"max_score":62,"avg_score":48}"#,
        )
        .expect("parse control event")
        .expect("known control event");

    assert_eq!(
        event,
        NativePublisherControlEvent::AdaptationRequest(NativeAdaptationRequest {
            publisher_id: "camera-01".to_string(),
            track: "camera/main/video".to_string(),
            target_state: NativeCongestionState::Congested,
            source: Some("subscriber_qoe".to_string()),
            reason: "subscriber_qoe_aggregate_congested".to_string(),
            sample_count: 3,
            bad_sample_count: 2,
            severe_sample_count: 0,
            max_score: Some(62),
            avg_score: Some(48),
        })
    );
}

#[test]
fn parses_keyframe_request_control_event() {
    let event = parse_publisher_control_event(
            r#"{"type":"video.keyframe.request","publisher_id":"camera-01","track":"camera/main/video","reason":"decoder_error","requested_by":"viewer-01"}"#,
        )
        .expect("parse control event")
        .expect("known control event");

    assert_eq!(
        event,
        NativePublisherControlEvent::KeyframeRequest(NativeKeyframeRequest {
            publisher_id: Some("camera-01".to_string()),
            track: "camera/main/video".to_string(),
            reason: Some("decoder_error".to_string()),
            requested_by: Some("viewer-01".to_string()),
        })
    );
}

#[test]
fn ignores_non_control_signaling_events() {
    let event = parse_publisher_control_event(r#"{"type":"room.snapshot","tracks":[]}"#)
        .expect("parse non-control event");

    assert_eq!(event, None);
}
