import {
  MOQ_APPLICATION_PAYLOAD_VERSION,
  MOQ_FETCH,
  MOQ_FETCH_HEADER,
  MOQ_FETCH_OK,
  MOQ_NO_DURATION,
  MOQ_OBJECT_DATAGRAM,
  MOQ_PUBLISH_DONE,
  MOQ_REQUEST_ERROR,
  MOQ_REQUEST_OK,
  MOQ_SETUP,
  MOQ_SUBGROUP_HEADER,
  MOQ_SUBSCRIBE_OK,
  payloadKindToWire,
  priorityFromMoq,
  priorityToMoq,
  wireToPayloadKind,
  type ObjectPriority,
  type PayloadKind,
} from "./media-protocol";
import type { Namespace, SessionResponse } from "./types";

export type EncodedObjectHeader = {
  track: string;
  groupId: bigint;
  objectId: bigint;
  sequence: bigint;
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
  sequence: number;
  captureTimestampUs: number;
  encodeTimestampUs: number;
  sendTimestampUs: number;
  relayIngestTimestampUs: number;
  relayFanoutTimestampUs: number;
  durationUs?: number;
  payloadLen: number;
  payload: Uint8Array;
};

/** Business namespace mapping used by the application signaling layer. */
export function moqtNamespaceFields(namespace: Namespace) {
  return ["tenant", namespace.tenant_id, "room", namespace.room_id, "publisher", namespace.publisher_id];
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
