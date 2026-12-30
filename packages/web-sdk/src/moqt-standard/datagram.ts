/** MOQT draft-23 object datagram codec (§11.3). */
import { datagramType, objectStatus, priority } from "../generated/moqt-constants";
import {
  byte,
  complete,
  fail,
  type OpaqueObject,
  parseObjectProperties,
  size,
  status,
  validateObject,
  writeObjectProperties,
  Writer,
} from "./wire";

export type Datagram = OpaqueObject & {
  trackAlias: bigint;
  endOfGroup: boolean;
  defaultPriority: boolean;
  zeroObjectId: boolean;
  statusOnly: boolean;
};

export function encodeDatagram(object: Datagram): Uint8Array {
  validateObject(object);
  if (object.zeroObjectId && object.objectId !== 0n) fail("ZERO_OBJECT_ID with nonzero ID");
  if (object.statusOnly && object.endOfGroup) fail("STATUS with END_OF_GROUP");
  if (!object.statusOnly && object.status !== objectStatus.NORMAL)
    fail("status requires STATUS flag");
  if (object.statusOnly && object.payload.length) fail("status datagram has payload");
  const t =
    (object.properties.length ? datagramType.PROPERTIES : 0) |
    (object.endOfGroup ? datagramType.END_OF_GROUP : 0) |
    (object.zeroObjectId ? datagramType.ZERO_OBJECT_ID : 0) |
    (object.defaultPriority ? datagramType.OMIT_PRIORITY : 0) |
    (object.statusOnly ? datagramType.STATUS : 0);
  const w = new Writer();
  w.vi(BigInt(t));
  w.vi(object.trackAlias);
  w.vi(object.groupId);
  if (!object.zeroObjectId) w.vi(object.objectId);
  if (!object.defaultPriority) w.u8(object.priority);
  if (object.properties.length) writeObjectProperties(w, object.properties);
  if (object.statusOnly) w.vi(BigInt(object.status));
  else w.bytes(object.payload);
  return w.finish();
}

export function decodeDatagram(
  bytes: Uint8Array,
  defaultPriority: number = priority.DEFAULT_PUBLISHER,
): Datagram {
  byte(defaultPriority);
  return complete(bytes, (r) => {
    const t = size(r.vi(), datagramType.TYPE_MASK);
    if (
      t & ~datagramType.TYPE_MASK ||
      (t & datagramType.CONFLICTING_FLAGS) === datagramType.CONFLICTING_FLAGS
    )
      fail("invalid datagram type");
    const trackAlias = r.vi(),
      groupId = r.vi(),
      objectId = t & datagramType.ZERO_OBJECT_ID ? 0n : r.vi(),
      priority = t & datagramType.OMIT_PRIORITY ? defaultPriority : r.u8();
    const properties = t & datagramType.PROPERTIES ? parseObjectProperties(r) : [];
    if (t & datagramType.PROPERTIES && !properties.length) fail("empty datagram properties");
    const code = t & datagramType.STATUS ? status(r.vi()) : objectStatus.NORMAL;
    const payload = t & datagramType.STATUS ? new Uint8Array(0) : r.take(bytes.length - r.offset);
    const object: Datagram = {
      trackAlias,
      groupId,
      objectId,
      priority,
      properties,
      status: code,
      payload,
      endOfGroup: !!(t & datagramType.END_OF_GROUP),
      defaultPriority: !!(t & datagramType.OMIT_PRIORITY),
      zeroObjectId: !!(t & datagramType.ZERO_OBJECT_ID),
      statusOnly: !!(t & datagramType.STATUS),
    };
    validateObject(object);
    return object;
  });
}
