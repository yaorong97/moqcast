export type PublishSource = "camera" | "screen";

export type SessionRole = "publisher" | "subscriber";

export type Namespace = {
  tenant_id: string;
  room_id: string;
  publisher_id: string;
};

export type SessionResponse = {
  session_id: string;
  endpoint: string;
  namespace: Namespace;
  token: string;
  media_certificate_hash?: number[];
  congestion_policy?: {
    write_sample_window: number;
    max_pending_objects: number;
    guarded_write_p95_ms: number;
    congested_write_p95_ms: number;
    severe_write_p95_ms: number;
    guarded_rtt_ms: number;
    congested_rtt_ms: number;
    severe_rtt_ms: number;
    guarded_loss_per_mille: number;
    congested_loss_per_mille: number;
    severe_loss_per_mille: number;
    severe_pto_count: number;
    send_rate_safety_margin_per_mille: number;
    guarded_pending_objects: number;
    congested_pending_objects: number;
    severe_pending_objects: number;
    guarded_pending_limit: number;
    congested_pending_limit: number;
    severe_pending_limit: number;
    guarded_object_age_ms: number;
    congested_object_age_ms: number;
    severe_object_age_ms: number;
    normal_delta_max_age_ms: number;
    guarded_delta_max_age_ms: number;
    congested_delta_max_age_ms: number;
    severe_delta_max_age_ms: number;
    guarded_video_profile_downshift_steps: number;
    congested_video_profile_downshift_steps: number;
    severe_video_profile_downshift_steps: number;
    guarded_video_bitrate_scale_per_mille: number;
    congested_video_bitrate_scale_per_mille: number;
    severe_video_bitrate_scale_per_mille: number;
    promote_hold_ms: number;
    recovery_hold_ms: number;
    profile_min_switch_interval_ms: number;
    profile_downgrade_hold_ms: number;
    profile_upgrade_hold_ms: number;
  };
  selected: {
    transport: string;
    moq_draft: string;
    object_format: string;
    media_protocol?: "moqt";
    video_codec?: string;
    audio_codec?: string;
    allowed_video_profiles: Array<{
      codec: string;
      width: number;
      height: number;
      fps: number;
      bitrate_bps: number;
    }>;
  };
};

export type TrackCatalogEntry = {
  namespace: Namespace;
  track: string;
  kind: "video" | "audio" | "data";
  codec: string;
  width?: number;
  height?: number;
  fps?: number;
  bitrate_bps?: number;
};

export type SignalingEvent<CongestionState extends string = string> =
  | {
      type: "room.snapshot";
      tracks: TrackCatalogEntry[];
    }
  | {
      type: "track.published";
      track: TrackCatalogEntry;
    }
  | {
      type: "track.unpublished";
      track: TrackCatalogEntry;
    }
  | {
      type: "session.closed";
      session_id: string;
      role: SessionRole;
    }
  | {
      type: "video.keyframe.request";
      track: string;
      publisher_id?: string;
      reason: string;
      requested_by?: string;
    }
  | {
      type: "subscriber.qoe.report";
      session_id?: string;
      publisher_id?: string;
      track: string;
      first_frame_ms?: number;
      receive_kbps: number;
      decode_fps: number;
      paint_fps: number;
      latency_ms?: number;
      receive_latency_ms?: number;
      receive_to_decode_ms?: number;
      decode_latency_ms?: number;
      paint_latency_ms?: number;
      decode_to_paint_ms?: number;
      audio_playout_queue_ms?: number;
      audio_playout_latency_ms?: number;
      av_sync_skew_ms?: number;
      av_sync_corrections?: number;
      audio_jitter_underflow_frames?: number;
      audio_jitter_dropped_frames?: number;
      video_decode_gap_count?: number;
      video_decode_max_gap_ms?: number;
      decode_errors: number;
      waiting_for_keyframe: boolean;
      relay_track_dropped_delta?: number;
      relay_track_slow_subscribers?: number;
      relay_subscriber_queued_objects?: number;
      relay_subscriber_queued_bytes?: number;
      relay_subscriber_slow_strikes?: number;
    }
  | {
      type: "publisher.adaptation.request";
      publisher_id: string;
      track: string;
      target_state: CongestionState;
      source?: string;
      reason: string;
      sample_count: number;
      bad_sample_count: number;
      severe_sample_count: number;
      max_score?: number;
      avg_score?: number;
    };

export type PublisherTelemetryReport = {
  type: "publisher.telemetry.report";
  session_id?: string;
  publisher_id?: string;
  track: string;
  video_delta_transport_mode: string;
  congestion_state: string;
  first_frame_ms?: number;
  congestion_state_since_ms?: number;
  congestion_transition_count?: number;
  congestion_candidate_state?: string;
  congestion_candidate_age_ms?: number;
  last_congestion_transition_from?: string;
  last_congestion_transition_to?: string;
  last_congestion_transition_dwell_ms?: number;
  video_profile: string;
  profile_age_ms?: number;
  profile_transition_count?: number;
  last_profile_transition_from?: string;
  last_profile_transition_to?: string;
  last_profile_transition_reason?: string;
  last_profile_transition_dwell_ms?: number;
  healthy_recovery_score?: number;
  healthy_recovery_age_ms?: number;
  profile_window_dropped_objects?: number;
  profile_window_playback_gaps?: number;
  profile_window_remote_adaptations?: number;
  send_kbps: number;
  pending_objects: number;
  pending_bytes: number;
  max_pending_objects: number;
  last_write_ms?: number;
  write_p50_ms: number;
  write_p95_ms: number;
  max_write_ms: number;
  last_object_age_ms?: number;
  max_object_age_ms: number;
  dropped_objects: number;
  dropped_video_delta_objects: number;
  decoder_queue_drops: number;
  keyframe_requests_sent: number;
  drop_reason_writer_missing: number;
  drop_reason_pending_limit: number;
  drop_reason_object_age: number;
  drop_reason_writer_slow: number;
  drop_reason_severe_congestion: number;
  drop_reason_dependency: number;
  drop_reason_encoder_queue: number;
  drop_reason_decoder_queue: number;
  datagram_preferred_objects: number;
  datagram_fallback_objects: number;
  datagram_fallback_ratio?: number;
  stream_sent_objects: number;
  qoe_reports_sent: number;
  qoe_reports_received: number;
  qoe_adaptation_requests_received: number;
  browser_rtt_ms?: number;
  browser_downlink_mbps?: number;
  media_transport_rtt_ms?: number;
  media_transport_smoothed_rtt_ms?: number;
  media_transport_min_rtt_ms?: number;
  media_transport_estimated_send_rate_kbps?: number;
  media_transport_datagrams_sent?: number;
  media_transport_datagrams_received?: number;
  media_transport_bytes_sent?: number;
  media_transport_bytes_received?: number;
  media_transport_packets_lost?: number;
  media_transport_packets_sent_delta?: number;
  media_transport_packets_lost_delta?: number;
  media_transport_loss_per_mille?: number;
  media_transport_pto_count_delta?: number;
  relay_track_dropped_delta?: number;
  relay_track_slow_subscribers?: number;
  relay_subscriber_queued_objects?: number;
  relay_subscriber_queued_bytes?: number;
  relay_subscriber_slow_strikes?: number;
  remote_congestion_state?: string;
  remote_congestion_source?: string;
  remote_congestion_reason?: string;
};

export type CreateSessionRequest = {
  role: SessionRole;
  tenant_id: string;
  room_id: string;
  user_id: string;
  target_publisher_id?: string;
  capabilities: {
    transports: string[];
    moq_draft: string;
    object_formats: string[];
    media_protocols: string[];
    video_codecs: Array<{
      codec: string;
      width: number;
      height: number;
      fps: number;
      bitrate_bps: number;
    }>;
    audio_codecs: Array<{
      codec: string;
      sample_rate: number;
      channels: number;
    }>;
    tracks: string[];
  };
};

export type BrowserClientConfig = {
  signalingBaseUrl: string;
  signalingWsUrl: string;
};

export function trimTrailingSlash(value: string) {
  return value.replace(/\/+$/, "");
}

export function firstConfiguredValue(...values: Array<string | undefined>) {
  for (const value of values) {
    if (value?.trim()) {
      return value.trim();
    }
  }
  throw new Error("missing runtime config value");
}

export function signalingWebSocketUrl(baseUrl: string) {
  const url = new URL("/v1/ws", baseUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

export function signalingWebSocketSessionUrl(baseUrl: string, session?: Pick<SessionResponse, "session_id" | "token">) {
  const url = new URL(baseUrl);
  if (session?.session_id) {
    url.searchParams.set("session_id", session.session_id);
  }
  if (session?.token) {
    url.searchParams.set("token", session.token);
  }
  return url.toString();
}

export function isPublishSource(value: unknown): value is PublishSource {
  return value === "camera" || value === "screen";
}

export function signalingFetchFailureHint(url: string, pageLocation: Location = window.location) {
  const target = new URL(url, pageLocation.href);
  const hints = [`当前页面 Origin=${pageLocation.origin}`];
  if (pageLocation.protocol === "https:" && target.protocol === "http:") {
    hints.push("HTTPS 页面不能请求 HTTP 信令地址，请改用 HTTPS/WSS 信令入口");
  }
  hints.push("请确认信令服务已启动，并且 CORS 允许当前页面 Origin");
  return hints.join("；");
}

export async function fetchSignaling(url: string, init: RequestInit, label: string) {
  try {
    return await fetch(url, init);
  } catch (error) {
    throw new Error(`${label} 连接失败：${String(error)}；URL=${url}；${signalingFetchFailureHint(url)}`);
  }
}

export class MoqCastBrowserClient {
  constructor(private readonly config: BrowserClientConfig) {}

  async createSession(request: CreateSessionRequest) {
    const sessionUrl = `${this.config.signalingBaseUrl}/v1/session`;
    const response = await fetchSignaling(sessionUrl, {
      method: "POST",
      headers: {
        "content-type": "application/json",
      },
      body: JSON.stringify(request),
    }, "创建信令 session");

    if (!response.ok) {
      throw new Error(`session request failed: ${response.status}`);
    }

    return (await response.json()) as SessionResponse;
  }

  async closeSession(session: SessionResponse) {
    const response = await fetchSignaling(`${this.config.signalingBaseUrl}/v1/session/${session.session_id}`, {
      method: "DELETE",
      headers: {
        authorization: `Bearer ${session.token}`,
      },
    }, "关闭信令 session");
    return response;
  }

  connectSignalingSocket(session: SessionResponse) {
    return new WebSocket(signalingWebSocketSessionUrl(this.config.signalingWsUrl, session));
  }

  sendSignalingEvent(socket: WebSocket | undefined, event: unknown) {
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      return false;
    }
    socket.send(JSON.stringify(event));
    return true;
  }
}
