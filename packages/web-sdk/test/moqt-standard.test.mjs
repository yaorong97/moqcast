import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import {
  MAX_U64,
  encodeVarint,
  readVarint,
  concatBytes,
  encodeFullTrackName,
  decodeFullTrackName,
  encodeNamespace,
  decodeNamespace,
  encodeProperties,
  decodeProperties,
  SubgroupEncoder,
  SubgroupDecoder,
  encodeSubgroupHeader,
  decodeSubgroupHeader,
  encodeDatagram,
  decodeDatagram,
  FetchEncoder,
  FetchDecoder,
  ControlDecoder,
  encodeControlFrame,
  decodeControlFrame,
  encodeStandardControl,
  decodeStandardControl,
  RequestIdAllocator,
  MoqtProtocolError,
} from "../src/moqt-standard.ts";
const hex = (s) => Uint8Array.from(Buffer.from(s.replaceAll(" ", ""), "hex"));
const text = (b) => Buffer.from(b).toString("hex");
const object = (overrides = {}) => ({
  groupId: 2n,
  objectId: 4n,
  subgroupId: 0n,
  priority: 128,
  properties: [],
  status: 0,
  payload: hex("aa"),
  ...overrides,
});
const header = (overrides = {}) => ({
  trackAlias: 1n,
  groupId: 2n,
  subgroupMode: "zero",
  priority: 128,
  properties: false,
  endOfGroup: false,
  firstObject: false,
  ...overrides,
});
const track = { namespace: [hex("ff00"), hex("80")], name: hex("00fe") };
function incremental(Decoder, bytes, ...args) {
  const d = new Decoder(...args);
  const events = [];
  for (const b of bytes) events.push(...d.push(Uint8Array.of(b)));
  d.finish();
  return events;
}
function atEverySplit(Decoder, bytes, ...args) {
  const expected = incremental(Decoder, bytes, ...args);
  for (let i = 0; i <= bytes.length; i++) {
    const d = new Decoder(...args);
    assert.deepEqual([...d.push(bytes.slice(0, i)), ...d.push(bytes.slice(i))], expected);
    d.finish();
  }
  return expected;
}

test("draft18 normative vi64 vectors use 1–9 bytes and retain all unsigned 64 bits", () => {
  for (const [value, encoded] of [
    [0n, "00"],
    [127n, "7f"],
    [128n, "8080"],
    [16383n, "bfff"],
    [16384n, "c04000"],
    [2097151n, "dfffff"],
    [2097152n, "e0200000"],
    [1n << 28n, "f010000000"],
    [1n << 35n, "f80800000000"],
    [1n << 42n, "fc040000000000"],
    [1n << 49n, "fe02000000000000"],
    [1n << 56n, "ff0100000000000000"],
    [MAX_U64, "ffffffffffffffffff"],
  ]) {
    assert.equal(text(encodeVarint(value)), encoded);
    assert.deepEqual(readVarint(hex(encoded)), { value, offset: encoded.length / 2 });
    for (let i = 0; i < encoded.length / 2; i++)
      assert.throws(() => readVarint(hex(encoded).slice(0, i)), MoqtProtocolError);
  }
  assert.equal(readVarint(hex("ff0000000000000001")).value, 1n); // nonminimal permitted §1.4.1
  assert.throws(() => encodeVarint(-1n));
  assert.throws(() => encodeVarint(MAX_U64 + 1n));
});

test("binary names stay opaque with namespace and full-name limits", () => {
  assert.equal(text(encodeFullTrackName(track)), "0202ff0001800200fe");
  assert.deepEqual(decodeFullTrackName(encodeFullTrackName(track)), track);
  assert.deepEqual(decodeNamespace(hex("00")), []);
  assert.deepEqual(decodeFullTrackName(hex("0000")), { namespace: [], name: new Uint8Array() });
  assert.throws(() => encodeNamespace([new Uint8Array()]));
  assert.throws(() => decodeNamespace(hex("0100")));
  assert.throws(() => decodeNamespace(hex("21")));
  assert.throws(() => encodeFullTrackName({ namespace: [new Uint8Array(4096)], name: hex("01") }));
  assert.throws(() =>
    decodeFullTrackName(concatBytes(encodeNamespace([new Uint8Array(4096)]), hex("0100"))),
  );
});

test("opaque properties delta-code absolute keys and choose parity from absolute type", () => {
  const properties = [
    { type: 2n, value: 9n },
    { type: 5n, value: hex("ff00") },
    { type: 6n, value: 128n },
  ];
  assert.equal(text(encodeProperties(properties)), "02090302ff00018080"); // delta1 is odd; absolute6 is even
  assert.deepEqual(decodeProperties(encodeProperties(properties)), properties);
  assert.deepEqual(decodeProperties(hex("05000100")), [
    { type: 5n, value: hex("") },
    { type: 6n, value: 0n },
  ]);
  assert.throws(() => encodeProperties([{ type: 1n, value: 3n }]));
  assert.throws(() => encodeProperties([{ type: 2n, value: hex("00") }]));
  assert.throws(() =>
    encodeProperties([
      { type: 5n, value: hex("") },
      { type: 2n, value: 1n },
    ]),
  );
  assert.throws(() => decodeProperties(concatBytes(encodeVarint(MAX_U64), hex("00"), hex("0100"))));
  assert.throws(() => decodeProperties(concatBytes(hex("01"), encodeVarint(65536n))));
  assert.throws(() => decodeProperties(hex("010201")));
});

test("subgroup shared vector supports multi-object delta+1 and zero-length status", () => {
  const h = header({ subgroupMode: "explicit", subgroupId: 3n, properties: true });
  const e = new SubgroupEncoder(h);
  const bytes = concatBytes(
    e.encodeHeader(),
    e.encodeObject(object()),
    e.encodeObject(object({ objectId: 5n, payload: hex("") })),
  );
  assert.equal(text(bytes), "1501020380040001aa00000000");
  const events = atEverySplit(SubgroupDecoder, bytes);
  assert.deepEqual(
    events.filter((x) => x.kind === "object").map((x) => x.object),
    [object({ subgroupId: 3n }), object({ subgroupId: 3n, objectId: 5n, payload: hex("") })],
  );
});

test("all 48 subgroup type variants resolve priority and subgroup modes", () => {
  let count = 0;
  for (let t = 0x10; t <= 0x7f; t++) {
    if (!(t & 0x10) || (t & 6) === 6) continue;
    const h = header({
      subgroupMode: (t & 6) === 4 ? "explicit" : (t & 6) === 2 ? "first-object" : "zero",
      subgroupId: (t & 6) === 4 ? 8n : undefined,
      priority: t & 0x20 ? undefined : 7,
      properties: !!(t & 1),
      endOfGroup: !!(t & 8),
      firstObject: !!(t & 0x40),
    });
    const e = new SubgroupEncoder(h);
    assert.equal(e.encodeHeader()[0], t);
    assert.deepEqual(decodeSubgroupHeader(e.encodeHeader()), h);
    const events = incremental(
      SubgroupDecoder,
      concatBytes(
        e.encodeHeader(),
        e.encodeObject(object()),
        e.encodeObject(object({ objectId: 8n })),
      ),
      19,
    );
    const objects = events.filter((x) => x.kind === "object").map((x) => x.object);
    assert.equal(objects[1].subgroupId, (t & 6) === 4 ? 8n : (t & 6) === 2 ? 4n : 0n);
    assert.equal(objects[1].priority, t & 0x20 ? 19 : 7);
    count++;
  }
  assert.equal(count, 48);
});

test("subgroup rejects reserved mode, overflow, terminal misuse and incomplete FIN", () => {
  for (const t of [0x16, 0x1f, 0x36, 0x7e, 0x80, 0x00])
    assert.throws(() => new SubgroupDecoder().push(encodeVarint(BigInt(t))), MoqtProtocolError);
  const e = new SubgroupEncoder(header());
  const end = e.encodeObject(object({ status: 3, payload: hex("") }));
  assert.throws(() => e.encodeObject(object({ objectId: 5n })));
  assert.throws(() => new SubgroupDecoder().push(concatBytes(e.encodeHeader(), end, hex("00"))));
  const overflow = new SubgroupDecoder();
  overflow.push(concatBytes(e.encodeHeader(), encodeVarint(MAX_U64), hex("01aa")));
  assert.throws(() => overflow.push(hex("00")));
  const d = new SubgroupDecoder();
  d.push(concatBytes(e.encodeHeader(), hex("0002aa")));
  assert.throws(() => d.finish());
  assert.throws(() => new SubgroupDecoder().finish());
  assert.throws(() =>
    new SubgroupEncoder(header({ properties: true })).encodeObject(
      object({ status: 4, payload: hex(""), properties: [{ type: 2n, value: 1n }] }),
    ),
  );
});

test("all 24 valid datagram variants and status/property constraints", () => {
  let count = 0;
  for (let t = 0; t < 48; t++) {
    if (t & 0x10 || (t & 0x22) === 0x22) continue;
    const o = {
      ...object({
        objectId: t & 4 ? 0n : 4n,
        payload: t & 0x20 ? hex("") : hex("ff00"),
        properties: t & 1 ? [{ type: 6n, value: 7n }] : [],
      }),
      trackAlias: MAX_U64,
      endOfGroup: !!(t & 2),
      zeroObjectId: !!(t & 4),
      defaultPriority: !!(t & 8),
      statusOnly: !!(t & 0x20),
    };
    const bytes = encodeDatagram(o);
    assert.equal(bytes[0], t);
    const decoded = decodeDatagram(bytes, 128);
    const { subgroupId: _unused, ...expected } = o;
    assert.deepEqual(decoded, expected);
    count++;
  }
  assert.equal(count, 24);
  for (const t of [0x10, 0x22, 0x23, 0x2f, 0x30])
    assert.throws(() => decodeDatagram(Uint8Array.of(t)));
  assert.throws(() => decodeDatagram(hex("010102048000"))); // PROPERTIES with empty block
  assert.throws(() => decodeDatagram(hex("210102048002020003"))); // properties on EndOfGroup
  assert.throws(() => decodeDatagram(hex("200102048002"))); // unknown status
  assert.throws(() => decodeDatagram(hex("20010204800300"))); // trailing data on status
  assert.equal(decodeDatagram(hex("200102048004")).status, 4);
});

test("FETCH shared vectors preserve delta rules and ascending/descending state", () => {
  for (const order of ["ascending", "descending"]) {
    const e = new FetchEncoder(MAX_U64, order);
    const objects = [
      object({ groupId: 10n }),
      object({ groupId: 10n, objectId: 5n }),
      object({ groupId: 10n, objectId: 9n }),
      object({
        groupId: order === "ascending" ? 13n : 7n,
        objectId: 0n,
        subgroupId: 3n,
        priority: 2,
        properties: [{ type: 5n, value: hex("ff") }],
      }),
      object({
        groupId: order === "ascending" ? 13n : 7n,
        objectId: 1n,
        subgroupId: 4n,
        priority: 2,
      }),
      object({
        groupId: order === "ascending" ? 13n : 7n,
        objectId: 2n,
        subgroupId: undefined,
        priority: 2,
      }),
    ];
    const first = e.encodeObject(objects[0]);
    assert.equal(text(first), "1c0a048001aa");
    const bytes = concatBytes(
      e.encodeHeader(),
      first,
      ...objects.slice(1).map((o) => e.encodeObject(o)),
    );
    assert.deepEqual(
      atEverySplit(FetchDecoder, bytes, order)
        .filter((x) => x.kind === "object")
        .map((x) => x.object),
      objects,
    );
  }
});

test("FETCH ranges are absolute, have no length/status and retain actual priority/subgroup", () => {
  const e = new FetchEncoder(0n);
  const a = object({ groupId: 2n, objectId: 4n, subgroupId: 8n, priority: 12 });
  const range = { kind: "unknown", groupId: 30n, objectId: 40n };
  const b = object({ groupId: 30n, objectId: 41n, subgroupId: 8n, priority: 12, payload: hex("") });
  const bytes = concatBytes(
    e.encodeHeader(),
    e.encodeObject(a),
    e.encodeRange(range),
    e.encodeObject(b),
  );
  const events = atEverySplit(FetchDecoder, bytes);
  assert.deepEqual(events.slice(1), [
    { kind: "object", object: a },
    { kind: "range", range },
    { kind: "object", object: b },
  ]);
  assert.equal(
    text(new FetchEncoder(0n).encodeRange({ kind: "nonexistent", groupId: 1n, objectId: 2n })),
    "808c0102",
  );
  // First range provides location but not prior priority/subgroup.
  assert.throws(() => new FetchDecoder().push(hex("0500808c01020000")));
  const firstRange = new FetchDecoder();
  assert.equal(firstRange.push(hex("0500808c0102100100")).at(-1).object.objectId, 3n);
  // Datagram low subgroup bits MUST be ignored, even on the first object.
  assert.equal(new FetchDecoder().push(hex("05005f01020000")).at(-1).object.subgroupId, undefined);
});

test("FETCH validates prior fields, flags, arithmetic and truncation", () => {
  for (const body of ["0000", "0c010200", "1d01028000", "1e01028000", "808000", "811000"])
    assert.throws(() => new FetchDecoder().push(concatBytes(hex("0500"), hex(body))));
  const descending = new FetchDecoder("descending");
  descending.push(hex("05001c00000000"));
  assert.throws(() => descending.push(hex("0c000000")));
  const ascending = new FetchDecoder();
  ascending.push(concatBytes(hex("05001c"), encodeVarint(MAX_U64), hex("000000")));
  assert.throws(() => ascending.push(hex("0c000000")));
  const objectOverflow = new FetchDecoder();
  objectOverflow.push(concatBytes(hex("05001c00"), encodeVarint(MAX_U64), hex("0000")));
  assert.throws(() => objectOverflow.push(hex("0000")));
  const d = new FetchDecoder();
  d.push(hex("05001c"));
  assert.throws(() => d.finish());
  assert.throws(() => new FetchDecoder().finish());
  // With explicit group delta but absent object delta: previous object ID + 1, not zero.
  const special = new FetchDecoder();
  const events = special.push(hex("05001c02048000080000"));
  assert.equal(events.at(-1).object.groupId, 3n);
  assert.equal(events.at(-1).object.objectId, 5n);
});

test("control framing is uint16 BE, vi64 and incremental across message boundaries", () => {
  const frames = [
    { type: 0x2f00n, payload: hex("0701ff") },
    { type: 3n, payload: hex("0100") },
  ];
  const bytes = concatBytes(...frames.map(encodeControlFrame));
  assert.equal(text(bytes), "af0000030701ff0300020100");
  assert.deepEqual(atEverySplit(ControlDecoder, bytes), frames);
  assert.deepEqual(decodeControlFrame(encodeControlFrame(frames[0])), frames[0]);
  assert.throws(() => encodeControlFrame({ type: 3n, payload: new Uint8Array(65536) }));
  assert.throws(() => decodeControlFrame(hex("03000201")));
  assert.throws(() => decodeControlFrame(hex("03000000")));
  const d = new ControlDecoder();
  d.push(hex("03000201"));
  assert.throws(() => d.finish());
  assert.throws(() => new ControlDecoder(3).push(hex("03000101")));
});

test("typed control requests keep binary names and bigint IDs; responses carry no request ID", () => {
  const parameters = [
    { type: 2n, value: 128n },
    { type: 9n, value: { groupId: MAX_U64, objectId: 2n } },
    { type: 16n, value: 1 },
    { type: 32n, value: 7 },
    { type: 34n, value: 2 },
  ];
  const properties = [
    { type: 6n, value: 128n },
    { type: 7n, value: hex("ff00") },
  ];
  const messages = [
    { kind: "setup", options: [{ type: 7n, value: hex("ff00") }] },
    { kind: "subscribe", requestId: MAX_U64, track, parameters },
    { kind: "publish", requestId: MAX_U64, track, trackAlias: MAX_U64, parameters, properties },
    { kind: "subscribe-ok", trackAlias: MAX_U64, parameters, properties },
    ...["relative", "absolute"].map((kind) => ({
      kind: "fetch",
      requestId: MAX_U64,
      fetch: { kind, joiningRequestId: MAX_U64, joiningStart: 8n },
      parameters,
    })),
    {
      kind: "fetch",
      requestId: MAX_U64,
      fetch: {
        kind: "standalone",
        track,
        start: { groupId: 0n, objectId: 0n },
        end: { groupId: MAX_U64, objectId: 0n },
      },
      parameters,
    },
    {
      kind: "fetch-ok",
      endOfTrack: true,
      end: { groupId: MAX_U64, objectId: 0n },
      parameters,
      properties,
    },
    { kind: "request-ok", parameters, properties: [] },
  ];
  const scoped = {
    subscribe: [2n, 16n, 32n, 34n],
    publish: [9n, 16n],
    "subscribe-ok": [9n],
    fetch: [32n, 34n],
    "fetch-ok": [],
    "request-ok": [2n, 9n, 16n, 32n, 34n],
  };
  for (const original of messages) {
    const message = original.parameters
      ? {
          ...original,
          parameters: original.parameters.filter((p) => scoped[original.kind].includes(p.type)),
        }
      : original;
    assert.deepEqual(
      decodeStandardControl(decodeControlFrame(encodeStandardControl(message))),
      message,
    );
  }
  assert.equal(
    text(
      encodeStandardControl({
        kind: "fetch-ok",
        endOfTrack: false,
        end: { groupId: 2n, objectId: 3n },
        parameters: [],
        properties: [],
      }),
    ),
    "18000400020300",
  );
  assert.throws(() => decodeStandardControl({ type: 3n, payload: hex("000000017f") })); // unknown parameter
  assert.throws(() => decodeStandardControl({ type: 0x16n, payload: hex("0004") }));
  assert.throws(() => decodeStandardControl({ type: 0x18n, payload: hex("02000000") }));
  assert.throws(() =>
    encodeStandardControl({
      kind: "subscribe",
      requestId: 0n,
      track,
      parameters: [{ type: 34n, value: 3 }],
    }),
  );
  assert.throws(() =>
    encodeStandardControl({
      kind: "subscribe",
      requestId: 0n,
      track,
      parameters: [
        { type: 2n, value: 1n },
        { type: 2n, value: 2n },
      ],
    }),
  );
});

test("all 128 FETCH flags obey subgroup/datagram and delta field rules", () => {
  for (let f = 0; f < 128; f++) {
    // Establish prior group2/object4/subgroup8/priority12 with a real object.
    const chunks = [hex("05001f0208040c00"), encodeVarint(BigInt(f))];
    if (f & 8) chunks.push(hex("00")); // next group3
    if (!(f & 0x40) && (f & 3) === 3) chunks.push(hex("07"));
    if (f & 4) chunks.push(hex("02"));
    if (f & 0x10) chunks.push(hex("09"));
    if (f & 0x20) chunks.push(hex("020601"));
    chunks.push(hex("01ff"));
    const bytes = concatBytes(...chunks),
      events = atEverySplit(FetchDecoder, bytes);
    assert.deepEqual(
      events.at(-1).object,
      object({
        groupId: f & 8 ? 3n : 2n,
        objectId: f & 4 ? (f & 8 ? 2n : 6n) : 5n,
        subgroupId: f & 0x40 ? undefined : [0n, 8n, 9n, 7n][f & 3],
        priority: f & 0x10 ? 9 : 12,
        properties: f & 0x20 ? [{ type: 6n, value: 1n }] : [],
        payload: hex("ff"),
      }),
    );
  }
});

test("request-error and publish-done carry bounded UTF-8 reasons, not request IDs", () => {
  for (const message of [
    { kind: "request-error", errorCode: 2n, retryInterval: 0n, reason: "denied" },
    {
      kind: "request-error",
      errorCode: 0x34n,
      retryInterval: 1n,
      reason: "redirect",
      redirect: { uri: "https://relay.test/moq", track },
    },
    { kind: "publish-done", statusCode: 0n, streamCount: MAX_U64, reason: "finished" },
  ])
    assert.deepEqual(
      decodeStandardControl(decodeControlFrame(encodeStandardControl(message))),
      message,
    );
  assert.equal(
    text(
      encodeStandardControl({
        kind: "request-error",
        errorCode: 2n,
        retryInterval: 0n,
        reason: "",
      }),
    ),
    "050003020000",
  );
  assert.throws(() =>
    encodeStandardControl({
      kind: "publish-done",
      statusCode: 0n,
      streamCount: 0n,
      reason: "x".repeat(1025),
    }),
  );
  assert.throws(() => decodeStandardControl({ type: 5n, payload: hex("020001ff") }));
  assert.throws(() =>
    encodeStandardControl({
      kind: "request-error",
      errorCode: 0x34n,
      retryInterval: 0n,
      reason: "",
    }),
  );
});

test("adversarial empty FIN, unknown control and declared sizes fail immediately and poison readers", () => {
  const empty = new SubgroupDecoder();
  empty.push(encodeSubgroupHeader(header()));
  assert.throws(() => empty.finish());
  const reset = new SubgroupDecoder();
  assert.equal(reset.push(encodeSubgroupHeader(header())).length, 1); // No finish on RESET.
  const subgroup = new SubgroupDecoder(128, 64);
  subgroup.push(encodeSubgroupHeader(header()));
  assert.throws(() => subgroup.push(concatBytes(hex("00"), encodeVarint(65n))));
  assert.throws(() => subgroup.push(hex("00")));
  const fetch = new FetchDecoder("ascending", 64);
  fetch.push(hex("0500"));
  assert.throws(() => fetch.push(concatBytes(hex("1c000000"), encodeVarint(65n))));
  assert.throws(() => fetch.finish());
  assert.throws(() => decodeProperties(hex("000000000000"), 2));
  const control = new ControlDecoder();
  assert.throws(() => control.push(hex("7f")));
  assert.throws(() => control.push(hex("07000100")));
  assert.throws(() => encodeControlFrame({ type: 127n, payload: hex("") }));
  assert.throws(() => decodeControlFrame(hex("7f0000")));
  const boundedControl = new ControlDecoder(4);
  assert.throws(() => boundedControl.push(hex("070005")));
  assert.throws(() =>
    encodeStandardControl({
      kind: "fetch",
      requestId: 0n,
      fetch: { kind: "relative", joiningRequestId: 0n, joiningStart: 0n },
      parameters: [{ type: 2n, value: 1n }],
    }),
  );
  assert.throws(() => decodeStandardControl({ type: 3n, payload: hex("000000010801") })); // EXPIRES invalid on SUBSCRIBE.
});

test("item limits bound each emitted collection, not legitimate long stream lifetime", () => {
  const decoder = new FetchDecoder("ascending", 1024, 3);
  decoder.push(hex("05001c00000000"));
  for (let i = 0; i < 3000; i++) assert.equal(decoder.push(hex("000000000000")).length, 3);
  decoder.finish();
  const over = new FetchDecoder("ascending", 1024, 3);
  over.push(hex("05001c00000000"));
  assert.throws(() => over.push(hex("0000000000000000")));
  assert.throws(() => over.push(hex("0000")));
});

test("literal cross-language draft18 manifest uses the same bytes as Rust", () => {
  const fixture = JSON.parse(
    readFileSync(
      path.join(process.env.MOQCAST_WORKSPACE_ROOT, "tests/fixtures/moqt-standard-draft18.json"),
      "utf8",
    ),
  );
  assert.equal(fixture.specification, "draft-ietf-moq-transport-18");
  for (const v of fixture.vectors) {
    const bytes = hex(v.hex);
    if (v.codec === "vi64") assert.equal(readVarint(bytes).value, BigInt(v.value));
    else if (v.codec === "properties")
      assert.deepEqual(
        decodeProperties(bytes),
        v.properties.map((p) => ({
          type: BigInt(p.type),
          value: p.integer !== undefined ? BigInt(p.integer) : hex(p.bytes),
        })),
      );
    else if (v.codec === "subgroup") {
      const events = atEverySplit(SubgroupDecoder, bytes),
        h = events[0].header;
      assert.equal(h.trackAlias, BigInt(v.track_alias));
      assert.equal(h.groupId, BigInt(v.group_id));
      assert.deepEqual(
        events.slice(1).map((e) => ({
          object_id: e.object.objectId.toString(),
          status: e.object.status,
          payload: text(e.object.payload),
        })),
        v.objects,
      );
    } else if (v.codec === "fetch") {
      const events = atEverySplit(FetchDecoder, bytes, v.order);
      assert.equal(events[0].requestId, BigInt(v.request_id));
      if (v.range)
        assert.deepEqual(events[1].range, {
          kind: v.range.kind,
          groupId: BigInt(v.range.group_id),
          objectId: BigInt(v.range.object_id),
        });
      else
        assert.deepEqual(
          events.slice(1).map((e) => ({
            group_id: e.object.groupId.toString(),
            object_id: e.object.objectId.toString(),
            subgroup_id: e.object.subgroupId.toString(),
            priority: e.object.priority,
            payload: text(e.object.payload),
          })),
          v.objects,
        );
    } else if (v.codec === "datagram") {
      const d = decodeDatagram(bytes);
      assert.equal(d.trackAlias, BigInt(v.track_alias));
      assert.equal(d.status, v.status);
      assert.equal(text(d.payload), v.payload);
    } else if (v.codec === "control")
      assert.deepEqual(decodeControlFrame(bytes), {
        type: BigInt(v.type),
        payload: hex(v.payload),
      });
    else assert.fail("unknown fixture codec");
  }
  for (const v of fixture.invalid_vectors)
    assert.throws(() => {
      if (v.codec === "subgroup") incremental(SubgroupDecoder, hex(v.hex));
      else if (v.codec === "fetch") incremental(FetchDecoder, hex(v.hex));
      else decodeDatagram(hex(v.hex));
    });
});

test("request allocator validates peer parity, duplicates and full-width IDs", () => {
  const client = new RequestIdAllocator("client"),
    server = new RequestIdAllocator("server");
  assert.equal(client.allocate(), 0n);
  assert.equal(client.allocate(), 2n);
  assert.equal(server.allocate(), 1n);
  client.acceptPeer(MAX_U64);
  assert.throws(() => client.acceptPeer(MAX_U64));
  assert.throws(() => client.acceptPeer(0n));
  server.acceptPeer(MAX_U64 - 1n);
  assert.throws(() => server.acceptPeer(1n));
});
