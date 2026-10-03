import type {
  CreateSessionRequest as WireSessionRequest,
  CreateSessionResponse as WireSessionResponse,
  ServerSignalingMessage,
  ClientSignalingMessage,
  RelayStatsResponse as WireRelayStats,
} from "../generated";
import type { TrackCatalogEntry as WireTrack } from "../generated/server-signaling-message";
import type {
  RelayTrackStats as WireRelayTrackStats,
  RelaySubscriberStats as WireRelaySubscriberStats,
  RelayReplayGroupStats as WireRelayReplayGroupStats,
} from "../generated/relay-stats-response";

/** SDK objects use undefined for absent optional values; wire DTOs may use null. */
export type WithoutNull<T> = T extends null ? undefined
  : T extends Array<infer Item> ? Array<WithoutNull<Item>>
  : T extends object ? { [Key in keyof T]: WithoutNull<T[Key]> }
  : T;

type OptionalFields<T, Keys extends keyof T> = Omit<T, Keys> & Partial<Pick<T, Keys>>;

export type FlatMessage<Message> = Message extends { type: infer Type; payload: infer Payload }
  ? { type: Type } & WithoutNull<Payload>
  : never;

export type SessionRole = WireSessionRequest["role"];
export type Namespace = WireSessionResponse["namespace"];
export type CongestionPolicy = WireSessionResponse["congestion_policy"];
export type TrackCatalogEntry = WithoutNull<WireTrack>;

type SelectedCapabilities = WithoutNull<WireSessionResponse["selected"]>;
export type SessionResponse = Omit<WithoutNull<WireSessionResponse>, "selected"> & {
  // Older peers can omit this list; decoding supplies an empty list.
  selected: SelectedCapabilities & {
    allowed_video_profiles: NonNullable<SelectedCapabilities["allowed_video_profiles"]>;
  };
};

// Callers supply capabilities and identity; the SDK adds the protocol version.
export type CreateSessionRequest = Omit<WithoutNull<WireSessionRequest>, "schema_version">;

export type ClientSignalingEvent = FlatMessage<ClientSignalingMessage>;
type ServerEvent = FlatMessage<ServerSignalingMessage>;
type AdaptationEvent = Extract<ServerEvent, { type: "publisher.adaptation.request" }>;

// Keep the SDK's generic state and optional adaptation annotations for callers.
// Inbound messages still have to satisfy the generated server wire validator.
export type SignalingEvent<CongestionState extends string = string> =
  | Exclude<ServerEvent, { type: "publisher.adaptation.request" }>
  | (OptionalFields<Omit<AdaptationEvent, "target_state">, "source" | "max_score" | "avg_score"> & {
      target_state: CongestionState;
    })
  // This historical SDK union also models locally constructed outgoing QoE.
  | Extract<ClientSignalingEvent, { type: "subscriber.qoe.report" }>;

export type PublisherTelemetryReport = Extract<ClientSignalingEvent, { type: "publisher.telemetry.report" }>;

// Preserve optional observation fields in the SDK view. Runtime wire validation
// remains strict: these aliases do not make incomplete network responses valid.
type OptionalRelayCounters =
  | "queued_fanout_objects" | "subscriber_queue_dropped_delta" | "subscriber_queue_dropped_non_delta"
  | "slow_subscribers" | "slow_subscriber_disconnects" | "ingested_datagram_objects"
  | "ingested_datagram_bytes" | "fanout_datagram_objects" | "fanout_datagram_send_failures"
  | "fanout_stream_objects";

export type RelayTrackStats = OptionalFields<WireRelayTrackStats,
  "ingested_datagram_objects" | "ingested_datagram_bytes" | "fanout_datagram_objects"
  | "fanout_datagram_send_failures" | "fanout_stream_objects">;
export type RelaySubscriberStats = WireRelaySubscriberStats;
export type RelayReplayGroupStats = WireRelayReplayGroupStats;
export type RelayStatsResponse = OptionalFields<
  Omit<WireRelayStats, "track_stats" | "subscriber_stats">, OptionalRelayCounters
> & {
  track_stats?: RelayTrackStats[];
  subscriber_stats?: RelaySubscriberStats[];
};
