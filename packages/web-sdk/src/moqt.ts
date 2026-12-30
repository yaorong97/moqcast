import type { ObjectPriority, PayloadKind } from "./media-protocol";
import type { Namespace, SessionResponse } from "./protocol/types";

/**
 * `groupId`/`objectId` form the MOQT Location. Object IDs are scoped to their
 * Group, so `(groupId, objectId)` is the only track-wide order on the wire.
 */
export type EncodedObjectHeader = {
  track: string;
  groupId: bigint;
  objectId: bigint;
  captureTimestampUs: bigint;
  encodeTimestampUs: bigint;
  sendTimestampUs: bigint;
  durationUs?: bigint;
  priority: ObjectPriority;
  payloadKind: PayloadKind;
};

export type DecodedMoqtObject = {
  trackAlias: number;
  groupId: bigint;
  objectId: bigint;
  priority: ObjectPriority;
  payloadKind: PayloadKind;
  captureTimestampUs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  durationUs?: number;
  payloadLen: number;
  payload: Uint8Array;
};

/** Orders MOQT Locations: by Group ID, then by Object ID within the Group. */
export function compareObjectLocation(
  a: { groupId: bigint; objectId: bigint },
  b: { groupId: bigint; objectId: bigint },
) {
  if (a.groupId !== b.groupId) return a.groupId < b.groupId ? -1 : 1;
  if (a.objectId !== b.objectId) return a.objectId < b.objectId ? -1 : 1;
  return 0;
}

/** Business namespace mapping used by the application signaling layer. */
export function moqtNamespaceFields(namespace: Namespace) {
  return [
    "tenant",
    namespace.tenant_id,
    "room",
    namespace.room_id,
    "publisher",
    namespace.publisher_id,
  ];
}

export function makeMediaTransportOptions(session?: SessionResponse) {
  const options: WebTransportOptions = {
    allowPooling: false,
    congestionControl: "low-latency",
  };
  if (session?.media_certificate_hash?.length) {
    options.serverCertificateHashes = [
      {
        algorithm: "sha-256",
        value: new Uint8Array(session.media_certificate_hash),
      },
    ];
  }
  return options;
}
