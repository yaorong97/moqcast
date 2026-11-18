// Compile-time contract checks, included in the SDK build (not executed in Node).
import {
  validateCreateSessionResponse,
  validateRelayStatsResponse,
  validateServerSignalingMessage,
  type ProtocolCreateSessionResponse,
  type ProtocolCreateSessionRequest,
  type ProtocolRelayStatsResponse,
  type ProtocolServerSignalingMessage,
  type SessionResponse,
  type CreateSessionRequest,
  type CongestionPolicy,
  type SignalingEvent,
  type ClientSignalingEvent,
  type PublisherTelemetryReport,
  type RelayStatsResponse,
} from "../src/index";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Assert<T extends true> = T;
type PolicyComesFromWire = Assert<
  Equal<CongestionPolicy, ProtocolCreateSessionResponse["congestion_policy"]>
>;
type SessionFieldsComeFromWire = Assert<
  Equal<keyof SessionResponse, keyof ProtocolCreateSessionResponse>
>;
type RequestFieldsComeFromWire = Assert<
  Equal<keyof CreateSessionRequest, Exclude<keyof ProtocolCreateSessionRequest, "schema_version">>
>;
type RelayFieldsComeFromWire = Assert<
  Equal<keyof RelayStatsResponse, keyof ProtocolRelayStatsResponse>
>;
type TelemetryComesFromClientEvent = Assert<
  Equal<
    PublisherTelemetryReport,
    Extract<ClientSignalingEvent, { type: "publisher.telemetry.report" }>
  >
>;

function validatorsNarrowUnknown(value: unknown) {
  if (validateCreateSessionResponse(value)) {
    const wire: ProtocolCreateSessionResponse = value;
    const certificate: number[] | null | undefined = wire.media_certificate_hash;
  }
  if (validateRelayStatsResponse(value)) {
    const wire: ProtocolRelayStatsResponse = value;
    const tracks: ProtocolRelayStatsResponse["track_stats"] = wire.track_stats;
  }
  if (validateServerSignalingMessage(value)) {
    const wire: ProtocolServerSignalingMessage = value;
    if (wire.type === "track.published") {
      const revision: number = wire.payload.revision;
    }
  }
}

function sdkViewsMatchProtocol(
  session: SessionResponse,
  stats: RelayStatsResponse,
  event: SignalingEvent<"normal" | "guarded">,
) {
  const certificate: number[] | undefined = session.media_certificate_hash;
  const profiles: NonNullable<ProtocolCreateSessionResponse["selected"]["allowed_video_profiles"]> =
    session.selected.allowed_video_profiles;
  const tracks: RelayStatsResponse["track_stats"] = undefined;
  if (event.type === "publisher.adaptation.request") {
    const state: "normal" | "guarded" = event.target_state;
    const score: number | undefined = event.max_score;
  }
  if (event.type === "track.published") {
    const width: number | undefined = event.track.width;
    const revision: number = event.revision;
  }
  // @ts-expect-error Only the generated protocol version is a valid response version.
  const wrongVersion: SessionResponse["schema_version"] = 2;
  // @ts-expect-error Incoming track events must carry the server revision.
  const incompleteEvent: SignalingEvent = {
    type: "track.published",
    track: { namespace: session.namespace, track: "video", kind: "video", codec: "vp8" },
  };
  const outgoingEvent: ClientSignalingEvent = {
    type: "track.published",
    track: { namespace: session.namespace, track: "video", kind: "video", codec: "vp8" },
  };
  // @ts-expect-error QoE reports are outgoing client events, not server events.
  const incomingQoe: SignalingEvent["type"] = "subscriber.qoe.report";
}
