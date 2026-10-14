//! Minimal Android FFI boundary.
//!
//! Kotlin owns CameraX/MediaCodec/AudioRecord/AudioTrack and calls this
//! synchronous C ABI from a coroutine or worker thread. Rust owns session
//! creation, signaling, MOQT wire encoding and the shared Web/Linux policy.

use moqcast_client::{
    encode_mca1_audio_payload, media_object, NativeClient, NativeClientConfig,
    NativePublisherSession, NativePublisherSessionConfig, NativeSenderControllerConfig,
    NativeSubscriberSession, NativeSubscriberSessionConfig, NativeVideoProfile,
    ReceivedMediaObject,
};
use moqcast_core::{ObjectPriority, PayloadKind};
use reqwest::Url;
use serde::Deserialize;
use std::ffi::{c_char, CStr, CString};
use std::future::Future;
use std::ptr;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::{watch, Mutex};

#[derive(Debug, Deserialize)]
struct PublisherConfig {
    signaling_url: String,
    tenant_id: String,
    room_id: String,
    user_id: String,
    track: String,
    codec: String,
    width: u32,
    height: u32,
    fps: u32,
    bitrate_bps: u32,
    #[serde(default)]
    insecure: bool,
    #[serde(default)]
    audio_track: Option<String>,
    #[serde(default = "default_audio_sample_rate")]
    audio_sample_rate: u32,
    #[serde(default = "default_audio_channels")]
    audio_channels: u8,
    #[serde(default = "default_audio_bitrate")]
    audio_bitrate_bps: u32,
}

fn default_audio_sample_rate() -> u32 {
    48_000
}
fn default_audio_channels() -> u8 {
    2
}
fn default_audio_bitrate() -> u32 {
    64_000
}

pub struct AndroidPublisher {
    runtime: Runtime,
    session: NativePublisherSession,
    track: String,
    group_id: u64,
    object_id: u64,
    media_clock: WallClockAnchor,
    audio_track: Option<String>,
    audio_group_id: u64,
    audio_object_id: u64,
    audio_sample_rate: u32,
    audio_channels: u8,
}

/// Maps capture time onto the wall clock. LOC Timestamp without a Timescale is
/// Unix-epoch microseconds, while Kotlin passes `CLOCK_MONOTONIC` microseconds
/// for both tracks. One publisher-wide anchor, taken at the first object of
/// either track, keeps audio and video on the same timeline.
#[derive(Default)]
struct WallClockAnchor {
    offset_us: Option<i128>,
}

impl WallClockAnchor {
    fn wall_clock_us(&mut self, media_timestamp_us: u64) -> u64 {
        let offset = *self.offset_us.get_or_insert_with(|| {
            i128::from(wall_clock_timestamp_us()) - i128::from(media_timestamp_us)
        });
        u64::try_from(i128::from(media_timestamp_us) + offset).unwrap_or(0)
    }
}

fn wall_clock_timestamp_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64)
}

pub struct AndroidSubscriber {
    runtime: Runtime,
    session: Mutex<Option<NativeSubscriberSession>>,
    cancelled: watch::Sender<bool>,
}

// The watch value never returns to false. A fresh receiver sees cancellation
// even when cancel happened before a call started, unlike a notification permit.
async fn until_cancelled<T>(
    mut cancelled: watch::Receiver<bool>,
    operation: impl Future<Output = T>,
) -> Option<T> {
    if *cancelled.borrow() {
        return None;
    }
    tokio::select! {
        biased;
        _ = cancelled.wait_for(|value| *value) => None,
        result = operation => Some(result),
    }
}

#[repr(C)]
pub struct AndroidMediaObject {
    pub kind: u32, // 1 = video, 2 = audio
    pub payload: *mut u8,
    pub payload_len: usize,
    pub timestamp_us: u64,
    pub duration_us: u64,
    pub keyframe: bool,
}

fn error_ptr(error: impl std::fmt::Display) -> *mut c_char {
    CString::new(error.to_string())
        .unwrap_or_else(|_| CString::new("ffi error").unwrap())
        .into_raw()
}

/// Returns a static SDK version string. The returned pointer must not be freed.
#[no_mangle]
pub extern "C" fn moqcast_android_sdk_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

/// Frees an error string returned by this crate.
///
/// # Safety
/// A non-null `value` must be an unmodified error string returned by this crate,
/// and must not have been freed already.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_free_string(value: *mut c_char) {
    if !value.is_null() {
        drop(CString::from_raw(value));
    }
}

/// Creates a publisher from a JSON config. Returns null on failure and writes
/// a human-readable error to `error_out` (owned by the caller after return).
///
/// # Safety
/// Non-null `config_json` must point to a readable NUL-terminated string for
/// the duration of the call. Non-null `error_out` must be aligned, writable,
/// and exclusively accessible; free returned errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_create(
    config_json: *const c_char,
    error_out: *mut *mut c_char,
) -> *mut AndroidPublisher {
    if config_json.is_null() {
        if !error_out.is_null() {
            *error_out = error_ptr("config_json is null");
        }
        return ptr::null_mut();
    }
    let result = (|| -> anyhow::Result<AndroidPublisher> {
        let config: PublisherConfig = serde_json::from_str(CStr::from_ptr(config_json).to_str()?)?;
        if config.signaling_url.trim().is_empty()
            || config.tenant_id.trim().is_empty()
            || config.room_id.trim().is_empty()
            || config.user_id.trim().is_empty()
            || config.track.trim().is_empty()
        {
            anyhow::bail!("signaling_url, tenant_id, room_id, user_id and track are required");
        }
        if config.width == 0 || config.height == 0 || config.fps == 0 || config.bitrate_bps == 0 {
            anyhow::bail!("video width, height, fps and bitrate_bps must be greater than zero");
        }
        let signaling_url = Url::parse(&config.signaling_url)?;
        let audio_profile =
            config
                .audio_track
                .as_ref()
                .map(|track| moqcast_client::NativeAudioProfile {
                    track: track.clone(),
                    codec: "opus".to_string(),
                    sample_rate: config.audio_sample_rate,
                    channels: config.audio_channels,
                    bitrate_bps: Some(config.audio_bitrate_bps),
                });
        let client = NativeClient::new(NativeClientConfig {
            signaling_url,
            allow_insecure_certificate: config.insecure,
        });
        let runtime = Runtime::new()?;
        let session = runtime.block_on(client.start_publisher_session(
            NativePublisherSessionConfig {
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                video_profiles: vec![NativeVideoProfile {
                    track: config.track.clone(),
                    codec: config.codec,
                    width: config.width,
                    height: config.height,
                    fps: config.fps,
                    bitrate_bps: config.bitrate_bps,
                }],
                audio_profiles: audio_profile.into_iter().collect(),
                sender_controller: NativeSenderControllerConfig::default(),
            },
        ))?;
        Ok(AndroidPublisher {
            runtime,
            session,
            track: config.track,
            group_id: 0,
            object_id: 0,
            media_clock: WallClockAnchor::default(),
            audio_track: config.audio_track.filter(|track| !track.trim().is_empty()),
            audio_group_id: 0,
            audio_object_id: 0,
            audio_sample_rate: config.audio_sample_rate,
            audio_channels: config.audio_channels,
        })
    })();
    match result {
        Ok(publisher) => Box::into_raw(Box::new(publisher)),
        Err(error) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            ptr::null_mut()
        }
    }
}

/// Sends one encoded Opus packet wrapped in the shared MCA1 audio payload.
///
/// If the signaling WebSocket has been observed to be
/// closed (e.g. by the room's signaling server timing
/// out the publisher's session, or by an inbound-text
/// overflow disconnect), this call returns 0 with
/// `*error_out` set to a heap-allocated copy of the
/// string "signaling socket closed". The caller should
/// treat this as a fatal error for the publisher and
/// start a new publisher via
/// `moqcast_android_publisher_create` after calling
/// `moqcast_android_publisher_finish` on the current
/// handle.
///
/// # Safety
/// Non-null `publisher` must be a live handle from this crate, exclusively
/// accessible for this call. Non-null `payload` must reference `payload_len`
/// readable bytes in one allocation for the call, with length at most `isize::MAX`.
/// Non-null `error_out` must be aligned, writable, and exclusively accessible;
/// free returned errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_send_audio(
    publisher: *mut AndroidPublisher,
    payload: *const u8,
    payload_len: usize,
    timestamp_us: u64,
    duration_us: u64,
    error_out: *mut *mut c_char,
) -> i32 {
    if publisher.is_null() || payload.is_null() || payload_len == 0 {
        if !error_out.is_null() {
            *error_out = error_ptr("invalid publisher or audio payload");
        }
        return 0;
    }
    let publisher = &mut *publisher;
    if publisher.session.is_signaling_closed() {
        if !error_out.is_null() {
            *error_out = error_ptr("signaling socket closed");
        }
        return 0;
    }
    // Pop at most one queued Text frame from the inbound
    // buffer. We do not act on the frame (the Android
    // publisher does not maintain a room catalog) — the
    // important thing is that the frame does not accumulate.
    // At 30 fps, 10 room-events/s, the buffer stays well
    // under the 64-slot cap.
    // `try_drain_signaling_once` (non-blocking): the
    // blocking `drain_signaling_once` would park inside
    // `IncomingBuffer::recv` when the room is quiet,
    // holding the Kotlin encoder's monitor and locking
    // out `publisher_finish`. Empty buffer → returns
    // `None` immediately.
    let _ = publisher
        .runtime
        .block_on(publisher.session.try_drain_signaling_once());
    let Some(track) = publisher.audio_track.clone() else {
        if !error_out.is_null() {
            *error_out = error_ptr("audio track is not configured");
        }
        return 0;
    };
    let result = (|| -> anyhow::Result<()> {
        let packet = std::slice::from_raw_parts(payload, payload_len);
        let encoded = encode_mca1_audio_payload(
            packet,
            moqcast_client::AudioPayloadConfig {
                sample_rate: publisher.audio_sample_rate,
                channels: publisher.audio_channels,
            },
        )?;
        let object = media_object(
            track,
            publisher.audio_group_id,
            publisher.audio_object_id,
            publisher.media_clock.wall_clock_us(timestamp_us),
            Some(duration_us),
            ObjectPriority::Audio,
            PayloadKind::EncodedAudioBatch,
            encoded,
        );
        publisher
            .runtime
            .block_on(publisher.session.send(&object))?;
        publisher.audio_object_id = publisher.audio_object_id.saturating_add(1);
        Ok(())
    })();
    if let Err(error) = result {
        if !error_out.is_null() {
            *error_out = error_ptr(error);
        }
        0
    } else {
        1
    }
}

/// Sends one encoded video frame. `keyframe` starts a new MOQT group.
///
/// If the signaling WebSocket has been observed to be
/// closed (e.g. by the room's signaling server timing
/// out the publisher's session, or by an inbound-text
/// overflow disconnect), this call returns 0 with
/// `*error_out` set to a heap-allocated copy of the
/// string "signaling socket closed". The caller should
/// treat this as a fatal error for the publisher and
/// start a new publisher via
/// `moqcast_android_publisher_create` after calling
/// `moqcast_android_publisher_finish` on the current
/// handle.
///
/// # Safety
/// Non-null `publisher` must be a live handle from this crate, exclusively
/// accessible for this call. Non-null `payload` must reference `payload_len`
/// readable bytes in one allocation for the call, with length at most `isize::MAX`.
/// Non-null `error_out` must be aligned, writable, and exclusively accessible;
/// free returned errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_send_video(
    publisher: *mut AndroidPublisher,
    payload: *const u8,
    payload_len: usize,
    timestamp_us: u64,
    duration_us: u64,
    keyframe: bool,
    error_out: *mut *mut c_char,
) -> i32 {
    if publisher.is_null() || (payload.is_null() && payload_len != 0) {
        if !error_out.is_null() {
            *error_out = error_ptr("invalid publisher or payload");
        }
        return 0;
    }
    let publisher = &mut *publisher;
    if publisher.session.is_signaling_closed() {
        if !error_out.is_null() {
            *error_out = error_ptr("signaling socket closed");
        }
        return 0;
    }
    // Pop at most one queued Text frame from the inbound
    // buffer. We do not act on the frame (the Android
    // publisher does not maintain a room catalog) — the
    // important thing is that the frame does not accumulate.
    // At 30 fps, 10 room-events/s, the buffer stays well
    // under the 64-slot cap.
    // Non-blocking drain — see audio-send above.
    let _ = publisher
        .runtime
        .block_on(publisher.session.try_drain_signaling_once());
    let result = (|| -> anyhow::Result<()> {
        if keyframe {
            publisher.group_id = publisher.group_id.saturating_add(1);
            publisher.object_id = 0;
        }
        let object = media_object(
            publisher.track.clone(),
            publisher.group_id,
            publisher.object_id,
            publisher.media_clock.wall_clock_us(timestamp_us),
            Some(duration_us),
            if keyframe {
                ObjectPriority::VideoKeyframe
            } else {
                ObjectPriority::VideoDelta
            },
            PayloadKind::EncodedVideoChunk,
            std::slice::from_raw_parts(payload, payload_len).to_vec(),
        );
        publisher
            .runtime
            .block_on(publisher.session.send(&object))?;
        publisher.object_id = publisher.object_id.saturating_add(1);
        Ok(())
    })();
    if let Err(error) = result {
        if !error_out.is_null() {
            *error_out = error_ptr(error);
        }
        0
    } else {
        1
    }
}

/// Returns the shared SDK's latest recommended video bitrate, or zero before
/// the first media-rate observation. Android owns whether to apply this to
/// MediaCodec, so the default behavior remains shadow-only.
///
/// # Safety
/// Non-null `publisher` must be a live, aligned handle returned by this crate.
/// It must not be mutated or freed during this call.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_media_rate_target_bps(
    publisher: *const AndroidPublisher,
) -> u32 {
    publisher
        .as_ref()
        .and_then(|publisher| publisher.session.media_rate_estimate())
        .map(|estimate| estimate.target_bitrate_bps)
        .unwrap_or_default()
}

/// Updates the SDK with the bitrate Android actually applied to MediaCodec.
/// This keeps later capacity probes relative to the encoder's real target.
///
/// # Safety
/// Non-null `publisher` must be a live handle returned by this crate and
/// exclusively accessible for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_set_video_bitrate_bps(
    publisher: *mut AndroidPublisher,
    bitrate_bps: u32,
) {
    if let Some(publisher) = publisher.as_mut() {
        publisher
            .session
            .set_current_video_bitrate_bps(bitrate_bps.max(1));
    }
}

///
/// # Safety
/// Non-null `publisher` must be a live handle returned by this crate with
/// exclusive ownership. This call consumes it; it must never be used again.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_publisher_finish(publisher: *mut AndroidPublisher) {
    if publisher.is_null() {
        return;
    }
    let publisher = Box::from_raw(publisher);
    let _ = publisher.runtime.block_on(publisher.session.finish());
}

#[derive(Debug, Deserialize)]
struct SubscriberConfig {
    signaling_url: String,
    tenant_id: String,
    room_id: String,
    user_id: String,
    publisher_id: String,
    #[serde(default = "default_video_track")]
    video_track: String,
    #[serde(default)]
    audio_track: Option<String>,
    #[serde(default = "default_video_codec")]
    video_codec: String,
    #[serde(default = "default_video_width")]
    video_width: u32,
    #[serde(default = "default_video_height")]
    video_height: u32,
    #[serde(default = "default_video_fps")]
    video_fps: u32,
    #[serde(default = "default_video_bitrate")]
    video_bitrate_bps: u32,
    #[serde(default = "default_audio_sample_rate")]
    audio_sample_rate: u32,
    #[serde(default = "default_audio_channels")]
    audio_channels: u8,
    #[serde(default)]
    insecure: bool,
}

fn default_video_track() -> String {
    "camera/main/video".to_string()
}
fn default_video_codec() -> String {
    "h264".to_string()
}
fn default_video_width() -> u32 {
    1280
}
fn default_video_height() -> u32 {
    720
}
fn default_video_fps() -> u32 {
    30
}
fn default_video_bitrate() -> u32 {
    2_000_000
}

///
/// # Safety
/// Non-null `config_json` must point to a readable NUL-terminated string for
/// the duration of the call. Non-null `error_out` must be aligned, writable,
/// and exclusively accessible; free returned errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_subscriber_create(
    config_json: *const c_char,
    error_out: *mut *mut c_char,
) -> *mut AndroidSubscriber {
    if config_json.is_null() {
        if !error_out.is_null() {
            *error_out = error_ptr("config_json is null");
        }
        return ptr::null_mut();
    }
    let result = (|| -> anyhow::Result<AndroidSubscriber> {
        let config: SubscriberConfig = serde_json::from_str(CStr::from_ptr(config_json).to_str()?)?;
        let client = NativeClient::new(NativeClientConfig {
            signaling_url: Url::parse(&config.signaling_url)?,
            allow_insecure_certificate: config.insecure,
        });
        let runtime = Runtime::new()?;
        let audio_profiles = config
            .audio_track
            .clone()
            .map(|track| moqcast_client::NativeAudioProfile {
                track,
                codec: "opus".to_string(),
                sample_rate: config.audio_sample_rate,
                channels: config.audio_channels,
                bitrate_bps: None,
            })
            .into_iter()
            .collect();
        let session = runtime.block_on(client.start_subscriber_session(
            NativeSubscriberSessionConfig {
                tenant_id: config.tenant_id,
                room_id: config.room_id,
                user_id: config.user_id,
                publisher_id: config.publisher_id,
                video_profiles: vec![NativeVideoProfile {
                    track: config.video_track,
                    codec: config.video_codec,
                    width: config.video_width,
                    height: config.video_height,
                    fps: config.video_fps,
                    bitrate_bps: config.video_bitrate_bps,
                }],
                audio_profiles,
            },
        ))?;
        Ok(AndroidSubscriber {
            runtime,
            session: Mutex::new(Some(session)),
            cancelled: watch::channel(false).0,
        })
    })();
    match result {
        Ok(subscriber) => Box::into_raw(Box::new(subscriber)),
        Err(error) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            ptr::null_mut()
        }
    }
}

///
/// # Safety
/// Non-null `subscriber` must be a live, aligned handle from this crate; shared
/// next/keyframe/cancel calls may overlap, but finish must not run until ALL
/// calls return. Non-null `output` and `error_out` must be aligned,
/// writable, and exclusively accessible. Release any previous output payload
/// before reuse, and free returned errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_subscriber_next(
    subscriber: *mut AndroidSubscriber,
    output: *mut AndroidMediaObject,
    error_out: *mut *mut c_char,
) -> i32 {
    if subscriber.is_null() || output.is_null() {
        if !error_out.is_null() {
            *error_out = error_ptr("invalid subscriber or output");
        }
        return 0;
    }
    let subscriber = &*subscriber;
    let result =
        subscriber
            .runtime
            .block_on(until_cancelled(subscriber.cancelled.subscribe(), async {
                let mut guard = subscriber.session.lock().await;
                match guard.as_mut() {
                    Some(session) => {
                        if session.is_signaling_closed() {
                            return Err(anyhow::anyhow!("signaling socket closed"));
                        }
                        // Bind the closed future to a local so the
                        // `tokio::select!` below does not need both an
                        // immutable and a mutable borrow of `session`.
                        let closed = session.signaling_closed();
                        tokio::select! {
                            next = session.next() => next,
                            _ = closed => {
                                Err(anyhow::anyhow!("signaling socket closed"))
                            }
                        }
                    }
                    None => Ok(None),
                }
            }));
    let Some(result) = result else { return 0 };
    match result {
        Ok(Some(media)) => {
            let (kind, object) = match media {
                ReceivedMediaObject::Video(object) => (1, object),
                ReceivedMediaObject::Audio(object) => (2, object),
            };
            let timestamp_us = object.header.timing.capture_timestamp_us;
            let duration_us = object.header.duration_us.unwrap_or(0);
            let keyframe = object.header.priority == ObjectPriority::VideoKeyframe;
            let payload = object.payload.into_boxed_slice();
            let len = payload.len();
            let ptr = Box::into_raw(payload).cast::<u8>();
            *output = AndroidMediaObject {
                kind,
                payload: ptr,
                payload_len: len,
                timestamp_us,
                duration_us,
                keyframe,
            };
            1
        }
        Ok(None) => 0,
        Err(error) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            -1
        }
    }
}

/// Ask the publisher for a fresh keyframe so a newly joined decoder can start promptly.
///
/// # Safety
/// Non-null `subscriber` must be a live, aligned handle from this crate; shared
/// next/keyframe/cancel calls may overlap, but finish must not run until ALL
/// calls return. Non-null `track` and `reason` must point to readable
/// NUL-terminated strings for the call. Non-null `error_out` must be aligned,
/// writable, and exclusively accessible; free errors with `moqcast_android_free_string`.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_subscriber_request_keyframe(
    subscriber: *mut AndroidSubscriber,
    track: *const c_char,
    reason: *const c_char,
    error_out: *mut *mut c_char,
) -> i32 {
    if subscriber.is_null() || track.is_null() || reason.is_null() {
        if !error_out.is_null() {
            *error_out = error_ptr("invalid subscriber, track or reason");
        }
        return 0;
    }
    let subscriber = &*subscriber;
    let track = match CStr::from_ptr(track).to_str() {
        Ok(value) => value.to_owned(),
        Err(error) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            return 0;
        }
    };
    let reason = match CStr::from_ptr(reason).to_str() {
        Ok(value) => value.to_owned(),
        Err(error) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            return 0;
        }
    };
    let result =
        subscriber
            .runtime
            .block_on(until_cancelled(subscriber.cancelled.subscribe(), async {
                let mut guard = subscriber.session.lock().await;
                match guard.as_mut() {
                    Some(session) => session.request_keyframe(&track, &reason).await,
                    None => anyhow::bail!("subscriber is closed"),
                }
            }));
    match result {
        Some(Ok(())) => 1,
        Some(Err(error)) => {
            if !error_out.is_null() {
                *error_out = error_ptr(error);
            }
            0
        }
        None => 0,
    }
}

///
/// # Safety
/// Non-null `object` must point to an initialized, aligned, exclusively
/// accessible object returned by `moqcast_android_subscriber_next`. Its payload
/// and length must be unmodified, and no other owner may free that payload.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_media_object_free(object: *mut AndroidMediaObject) {
    if object.is_null() {
        return;
    }
    let object = &mut *object;
    if !object.payload.is_null() {
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(
            object.payload,
            object.payload_len,
        )));
    }
    object.payload = ptr::null_mut();
    object.payload_len = 0;
}

/// Signals cancellation without waiting for the session lock or entering Tokio.
/// Idempotent; all current and future next/keyframe calls will stop.
///
/// # Safety
/// A non-null handle must be live and aligned. May overlap next, keyframe and
/// cancel calls, but must not overlap finish or any handle deallocation.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_subscriber_cancel(subscriber: *const AndroidSubscriber) {
    if let Some(subscriber) = subscriber.as_ref() {
        subscriber.cancelled.send_replace(true);
    }
}

/// Consumes the handle once; graceful session shutdown is bounded to two seconds
/// and runtime shutdown to one second. Call on a background thread.
///
/// # Safety
/// Non-null `subscriber` must be a live, aligned handle with exclusive ownership.
/// ALL next/keyframe/cancel calls must have returned and no new calls may start.
/// This call consumes it exactly once; it must never be used again.
#[no_mangle]
pub unsafe extern "C" fn moqcast_android_subscriber_finish(subscriber: *mut AndroidSubscriber) {
    if subscriber.is_null() {
        return;
    }
    let AndroidSubscriber {
        runtime,
        session,
        cancelled,
    } = *Box::from_raw(subscriber);
    cancelled.send_replace(true);
    if let Some(session) = session.into_inner() {
        let _ = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), session.finish()).await
        });
    }
    runtime.shutdown_timeout(Duration::from_secs(1));
}

#[cfg(test)]
mod subscriber_cancel_tests {
    use super::*;

    #[test]
    fn ffi_cancel_can_overlap_next_and_keyframe_without_session_lock() {
        let subscriber = AndroidSubscriber {
            runtime: Runtime::new().unwrap(),
            session: Mutex::new(None),
            cancelled: watch::channel(false).0,
        };
        // Hold the lock: neither call can complete until cancellation wins.
        let held = subscriber.session.blocking_lock();
        std::thread::scope(|scope| {
            let next = scope.spawn(|| {
                let mut output = AndroidMediaObject {
                    kind: 0,
                    payload: ptr::null_mut(),
                    payload_len: 0,
                    timestamp_us: 0,
                    duration_us: 0,
                    keyframe: false,
                };
                unsafe {
                    moqcast_android_subscriber_next(
                        (&subscriber as *const AndroidSubscriber).cast_mut(),
                        &mut output,
                        ptr::null_mut(),
                    )
                }
            });
            let keyframe = scope.spawn(|| {
                let track = CString::new("camera/main/video").unwrap();
                let reason = CString::new("test").unwrap();
                unsafe {
                    moqcast_android_subscriber_request_keyframe(
                        (&subscriber as *const AndroidSubscriber).cast_mut(),
                        track.as_ptr(),
                        reason.as_ptr(),
                        ptr::null_mut(),
                    )
                }
            });
            unsafe { moqcast_android_subscriber_cancel(&subscriber) };
            assert_eq!(next.join().unwrap(), 0);
            assert_eq!(keyframe.join().unwrap(), 0);
        });
        drop(held);
    }

    #[tokio::test]
    async fn cancel_before_next_is_sticky() {
        let (cancel, _) = watch::channel(false);
        cancel.send_replace(true);
        for _ in 0..2 {
            assert_eq!(
                until_cancelled(cancel.subscribe(), async { 42 }).await,
                None
            );
        }
    }

    #[tokio::test]
    async fn cancel_interrupts_receive_and_keyframe_waits() {
        for _ in 0..2 {
            let (cancel, _) = watch::channel(false);
            let wait = until_cancelled(cancel.subscribe(), std::future::pending::<()>());
            let signal = async {
                tokio::task::yield_now().await;
                cancel.send_replace(true);
            };
            let (result, _) =
                tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(wait, signal) })
                    .await
                    .unwrap();
            assert!(result.is_none());
        }
    }

    #[tokio::test]
    async fn cancel_interrupts_session_lock_acquisition() {
        let session = Mutex::new(());
        let held = session.lock().await;
        let (cancel, _) = watch::channel(false);
        let wait = until_cancelled(cancel.subscribe(), session.lock());
        let signal = async {
            tokio::task::yield_now().await;
            cancel.send_replace(true);
        };
        let (result, _) =
            tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(wait, signal) })
                .await
                .unwrap();
        assert!(result.is_none());
        drop(held);
    }
}
