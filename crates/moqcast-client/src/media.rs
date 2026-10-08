//! Media profiles, capability negotiation, catalog entries, and object construction.

use anyhow::Result;
use moqcast_core::{
    AudioCodecCapability, ClientCapabilities, CreateSessionResponse, MediaObjectHeader,
    MediaObjectTiming, Namespace, ObjectPriority, PayloadKind, TrackName, VideoCodecCapability,
    CURRENT_MEDIA_PROTOCOL, ENCODED_FRAME_OBJECT_FORMAT, MOQ_DRAFT_VERSION,
};
use moqcast_transport::media::MediaObject;
use serde::{Deserialize, Serialize};

use crate::audio_payload::AudioPayloadConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeVideoProfile {
    pub track: String,
    pub codec: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_bps: u32,
}

impl NativeVideoProfile {
    pub fn codec_capability(&self) -> VideoCodecCapability {
        VideoCodecCapability {
            codec: normalize_codec_name(&self.codec),
            width: self.width,
            height: self.height,
            fps: self.fps,
            bitrate_bps: self.bitrate_bps,
        }
    }

    pub fn track_name(&self) -> TrackName {
        TrackName(self.track.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeAudioProfile {
    pub track: String,
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u8,
    pub bitrate_bps: Option<u32>,
}

impl NativeAudioProfile {
    pub fn codec_capability(&self) -> AudioCodecCapability {
        AudioCodecCapability {
            codec: normalize_codec_name(&self.codec),
            sample_rate: self.sample_rate,
            channels: self.channels,
        }
    }

    pub fn payload_config(&self) -> AudioPayloadConfig {
        AudioPayloadConfig {
            sample_rate: self.sample_rate,
            channels: self.channels,
        }
    }

    pub fn track_name(&self) -> TrackName {
        TrackName(self.track.clone())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct TrackCatalogEntry {
    pub namespace: Namespace,
    pub track: String,
    pub kind: String,
    pub codec: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub fps: Option<u32>,
    pub bitrate_bps: Option<u32>,
}

pub fn normalize_codec_name(codec: &str) -> String {
    codec.trim().to_ascii_lowercase()
}

pub fn ensure_supported_video_codec(codec: &str) -> Result<String> {
    let codec = normalize_codec_name(codec);
    match codec.as_str() {
        "vp8" | "h264" => Ok(codec),
        other => anyhow::bail!("unsupported video codec '{other}', expected vp8 or h264"),
    }
}

pub fn ensure_supported_audio_codec(codec: &str) -> Result<String> {
    let codec = normalize_codec_name(codec);
    match codec.as_str() {
        "opus" => Ok(codec),
        other => anyhow::bail!("unsupported audio codec '{other}', expected opus"),
    }
}

pub fn native_client_capabilities(
    video_profiles: &[NativeVideoProfile],
    audio_profiles: &[NativeAudioProfile],
) -> ClientCapabilities {
    let tracks = video_profiles
        .iter()
        .map(NativeVideoProfile::track_name)
        .chain(audio_profiles.iter().map(NativeAudioProfile::track_name))
        .collect();
    ClientCapabilities {
        transports: vec!["webtransport".to_string()],
        moq_draft: MOQ_DRAFT_VERSION.to_string(),
        object_formats: vec![ENCODED_FRAME_OBJECT_FORMAT.to_string()],
        media_protocols: vec![CURRENT_MEDIA_PROTOCOL],
        video_codecs: video_profiles
            .iter()
            .map(NativeVideoProfile::codec_capability)
            .collect(),
        audio_codecs: audio_profiles
            .iter()
            .map(NativeAudioProfile::codec_capability)
            .collect(),
        tracks,
    }
}

pub fn track_catalog_entries(
    namespace: &Namespace,
    video_profiles: &[NativeVideoProfile],
    audio_profiles: &[NativeAudioProfile],
) -> Vec<TrackCatalogEntry> {
    let video = video_profiles.iter().map(|profile| TrackCatalogEntry {
        namespace: namespace.clone(),
        track: profile.track.clone(),
        kind: "video".to_string(),
        codec: normalize_codec_name(&profile.codec),
        width: Some(profile.width),
        height: Some(profile.height),
        fps: Some(profile.fps),
        bitrate_bps: Some(profile.bitrate_bps),
    });
    let audio = audio_profiles.iter().map(|profile| TrackCatalogEntry {
        namespace: namespace.clone(),
        track: profile.track.clone(),
        kind: "audio".to_string(),
        codec: normalize_codec_name(&profile.codec),
        width: None,
        height: None,
        fps: None,
        bitrate_bps: profile.bitrate_bps,
    });
    video.chain(audio).collect()
}

// Preserve the public constructor's field-oriented API for native callers.
#[allow(clippy::too_many_arguments)]
pub fn media_object(
    track: impl Into<String>,
    group_id: u64,
    object_id: u64,
    sequence: u64,
    timestamp_us: u64,
    duration_us: Option<u64>,
    priority: ObjectPriority,
    payload_kind: PayloadKind,
    payload: Vec<u8>,
) -> MediaObject {
    MediaObject {
        header: MediaObjectHeader {
            track: TrackName(track.into()),
            group_id,
            object_id,
            sequence,
            timing: MediaObjectTiming::legacy(timestamp_us),
            duration_us,
            priority,
            payload_kind,
        },
        payload,
    }
}

pub fn namespace_for(session: &CreateSessionResponse) -> Namespace {
    session.namespace.clone()
}

/// Checks a local encoder configuration against the profile policy returned
/// with a signaling session.
pub fn video_profile_is_allowed(
    session: &CreateSessionResponse,
    profile: &moqcast_core::VideoCodecCapability,
) -> bool {
    session.selected.allows_video_profile(profile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{RoomId, UserId};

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
}
