import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { BrowserMediaConnection, BrowserPublisher, BrowserSubscriber } from "@moqcast/web-sdk";
import {
  SubgroupEncoder,
  FetchEncoder,
  concatBytes,
  encodeDatagram,
  encodeStandardControl,
  ControlDecoder,
  decodeStandardControl,
} from "../src/moqt-standard.ts";

const session = {
  endpoint: "https://relay.example/moq",
  token: "secret",
  namespace: { tenant_id: "t", room_id: "r", publisher_id: "p" },
  moq_version: "draft-23",
  object_format: "opaque",
};
const opaque = (id = 0n) => ({
  groupId: 1n,
  objectId: id,
  subgroupId: 0n,
  priority: 32,
  properties: [],
  status: 0,
  payload: new Uint8Array([255, Number(id)]),
});
const track = {
  namespace: [new Uint8Array([255, 0])],
  name: new Uint8Array([254]),
};
const response = (kind) =>
  new ReadableStream({
    start(c) {
      c.enqueue(encodeStandardControl(kind));
      c.close();
    },
  });
const connection = () => ({
  session,
  close() {},
});

for (const selected of ["", "other", undefined]) {
  test(`standard refuses selected protocol ${String(selected)} before SETUP`, async () => {
    const oldWindow = globalThis.window,
      oldTransport = globalThis.WebTransport;
    let options,
      writes = 0,
      closes = 0;
    globalThis.window = { WebTransport: true };
    globalThis.WebTransport = class {
      protocol = selected;
      ready = Promise.resolve();
      closed = new Promise(() => {});
      constructor(_url, value) {
        options = value;
      }
      createUnidirectionalStream() {
        writes++;
        throw new Error("must not initialize");
      }
      close() {
        closes++;
      }
    };
    try {
      const conn = new BrowserMediaConnection(session, "publisher");
      await assert.rejects(conn.ready, /did not select moqt-23/);
      assert.deepEqual(options.protocols, ["moqt-23"]);
      assert.equal(writes, 0);
      assert.equal(closes, 1);
    } finally {
      globalThis.window = oldWindow;
      globalThis.WebTransport = oldTransport;
    }
  });
}

test("standard opaque publisher preserves binary names and payload without v3 envelope", async () => {
  const requests = [],
    objects = [];
  const conn = connection();
  conn.transport = {
    createBidirectionalStream: async () => ({
      writable: new WritableStream({
        write(bytes) {
          const decoder = new ControlDecoder();
          requests.push(...decoder.push(bytes).map(decodeStandardControl));
        },
      }),
      readable: response({ kind: "request-ok", parameters: [] }),
    }),
    createUnidirectionalStream: async () =>
      new WritableStream({
        write(bytes) {
          objects.push(bytes);
        },
      }),
  };
  const publisher = new BrowserPublisher(conn);
  const result = await publisher.sendOpaque(track, opaque(2n));
  assert.equal(result.transport, "stream");
  assert.deepEqual(requests[0].track, track);
  const output = [];
  const sub = new BrowserSubscriber(connection(), {
    onOpaqueObject: (value) => output.push(value),
  });
  sub.alias = 0;
  sub.opaque = true;
  await sub.readStream(
    new ReadableStream({
      start(c) {
        c.enqueue(objects[0]);
        c.close();
      },
    }),
  );
  assert.deepEqual(output[0].payload, opaque(2n).payload);
});

test("standard subgroup incrementally delivers multiple objects before FIN", async () => {
  const encoder = new SubgroupEncoder({
    trackAlias: 0n,
    groupId: 1n,
    subgroupMode: "zero",
    priority: 32,
    properties: false,
    endOfGroup: false,
    firstObject: false,
  });
  const bytes = concatBytes(
    encoder.encodeHeader(),
    encoder.encodeObject(opaque()),
    encoder.encodeObject(opaque(1n)),
  );
  let input;
  const output = [];
  const stream = new ReadableStream({
    start(c) {
      input = c;
    },
  });
  const subscriber = new BrowserSubscriber(connection(), {
    onOpaqueObject: (value) => output.push(value.objectId),
  });
  subscriber.alias = 0;
  subscriber.opaque = true;
  const reading = subscriber.readStream(stream);
  for (const byte of bytes) input.enqueue(new Uint8Array([byte]));
  await delay(5);
  assert.deepEqual(output, [0n, 1n]);
  input.close();
  await reading;
  assert.equal(stream.locked, false);
});

test("standard FETCH routes only pending IDs and retires them at FIN", async () => {
  const output = [],
    subscriber = new BrowserSubscriber(connection(), {
      onOpaqueObject: (value) => output.push(value),
    });
  subscriber.alias = 0;
  subscriber.opaque = true;
  const encoder = new FetchEncoder(8n);
  const bytes = concatBytes(
    encoder.encodeHeader(),
    encoder.encodeObject(opaque()),
    encoder.encodeObject(opaque(1n)),
  );
  const stream = () =>
    new ReadableStream({
      start(c) {
        for (const byte of bytes) c.enqueue(new Uint8Array([byte]));
        c.close();
      },
    });
  await assert.rejects(subscriber.readStream(stream()), /unsolicited/);
  subscriber.pendingFetches.set(8n, { alias: 0n, active: false });
  await subscriber.readStream(stream());
  assert.deepEqual(
    output.map((value) => value.fetchRequestId),
    [8n, 8n],
  );
  assert.equal(subscriber.pendingFetches.size, 0);
  await assert.rejects(subscriber.readStream(stream()), /unsolicited/);
});

test("malformed standard datagram is isolated and later datagram still delivers", async () => {
  const output = [],
    errors = [],
    conn = connection();
  const bytes = encodeDatagram({
    ...opaque(),
    trackAlias: 0n,
    defaultPriority: false,
    zeroObjectId: false,
    statusOnly: false,
    endOfGroup: false,
  });
  conn.transport = {
    datagrams: {
      readable: new ReadableStream({
        start(c) {
          c.enqueue(new Uint8Array([255]));
          c.enqueue(bytes);
          c.close();
        },
      }),
    },
    incomingUnidirectionalStreams: new ReadableStream({
      start(c) {
        c.close();
      },
    }),
  };
  const subscriber = new BrowserSubscriber(conn, {
    onOpaqueObject: (value) => output.push(value),
    onError: (error) => errors.push(error),
  });
  subscriber.alias = 0;
  subscriber.opaque = true;
  subscriber.startReaders();
  await delay(5);
  assert.equal(errors.length, 1);
  assert.equal(output.length, 1);
  subscriber.close();
});

test("standard FETCH registers request ID before opening, cleans failures", async () => {
  let release;
  const conn = connection();
  conn.transport = {
    datagrams: {
      readable: new ReadableStream({
        start(c) {
          c.close();
        },
      }),
    },
    incomingUnidirectionalStreams: new ReadableStream({
      start(c) {
        c.close();
      },
    }),
    createBidirectionalStream: () =>
      new Promise((resolve) => {
        release = resolve;
      }),
  };
  const subscriber = new BrowserSubscriber(conn);
  subscriber.alias = 0;
  subscriber.subscriptionId = 2;
  const fetching = subscriber.requestFetch({ track });
  assert.equal(subscriber.pendingFetches.has(0n), true);
  release({
    writable: new WritableStream(),
    readable: response({ kind: "publish-done", statusCode: 0n, streamCount: 0n, reason: "" }),
  });
  await assert.rejects(fetching, /REQUEST_OK/);
  assert.equal(subscriber.pendingFetches.size, 0);
});

test("duplicate FETCH cannot retire the original pending stream association", async () => {
  const output = [];
  const subscriber = new BrowserSubscriber(connection(), {
    onOpaqueObject: (value) => output.push(value),
  });
  subscriber.alias = 0;
  subscriber.opaque = true;
  subscriber.pendingFetches.set(12n, { alias: 0n, active: false });
  const encoder = new FetchEncoder(12n);
  let input;
  const original = new ReadableStream({
    start(c) {
      input = c;
    },
  });
  const reading = subscriber.readStream(original);
  input.enqueue(encoder.encodeHeader());
  await delay(5);
  await assert.rejects(
    subscriber.readStream(
      new ReadableStream({
        start(c) {
          c.enqueue(new FetchEncoder(12n).encodeHeader());
          c.close();
        },
      }),
    ),
    /duplicate/,
  );
  assert.equal(subscriber.pendingFetches.get(12n)?.active, true);
  input.enqueue(encoder.encodeObject(opaque()));
  input.close();
  await reading;
  assert.equal(output.length, 1);
  assert.equal(subscriber.pendingFetches.size, 0);
});

test("opaque subscription retains full unsigned 64-bit track alias", async () => {
  const conn = connection();
  const alias = (1n << 64n) - 1n;
  conn.transport = {
    createBidirectionalStream: async () => ({
      writable: new WritableStream(),
      readable: response({
        kind: "subscribe-ok",
        trackAlias: alias,
        parameters: [],
        properties: [],
      }),
    }),
    datagrams: {
      readable: new ReadableStream({
        start(c) {
          c.close();
        },
      }),
    },
    incomingUnidirectionalStreams: new ReadableStream({
      start(c) {
        c.close();
      },
    }),
  };
  const output = [];
  const subscriber = new BrowserSubscriber(conn, {
    onOpaqueObject: (value) => output.push(value),
  });
  assert.equal(await subscriber.subscribeOpaqueTrack(track), alias);
  const encoder = new SubgroupEncoder({
    trackAlias: alias,
    groupId: 1n,
    subgroupMode: "zero",
    priority: 32,
    properties: false,
    endOfGroup: false,
    firstObject: false,
  });
  await subscriber.readStream(
    new ReadableStream({
      start(c) {
        c.enqueue(concatBytes(encoder.encodeHeader(), encoder.encodeObject(opaque())));
        c.close();
      },
    }),
  );
  assert.equal(output[0].trackAlias, alias);
  subscriber.close();
});

test("standard delivery forwards payload bytes without an application envelope", async () => {
  const frames = [],
    conn = connection();
  conn.transport = {
    createBidirectionalStream: async () => ({
      writable: new WritableStream(),
      readable: response({ kind: "request-ok", parameters: [] }),
    }),
    createUnidirectionalStream: async () =>
      new WritableStream({
        write(bytes) {
          frames.push(bytes);
        },
      }),
    datagrams: { maxDatagramSize: 1200 },
  };
  const publisher = new BrowserPublisher(conn);
  const header = {
    track: "camera/main/video",
    groupId: 9n,
    objectId: 3n,
    captureTimestampUs: 10n,
    encodeTimestampUs: 20n,
    sendTimestampUs: 30n,
    durationUs: 40n,
    priority: "video_keyframe",
    payloadKind: "encoded_video_chunk",
  };
  await publisher.send({ header, payload: new Uint8Array([4, 5, 6]) });
  const media = [],
    wire = [];
  const subscriber = new BrowserSubscriber(connection(), {
    onObject: (object) => media.push(object),
    onOpaqueObject: (object) => wire.push(object),
  });
  subscriber.alias = 0;
  await subscriber.readStream(
    new ReadableStream({
      start(c) {
        c.enqueue(frames[0]);
        c.close();
      },
    }),
  );
  assert.equal(wire[0].payload[0], 4);
  assert.equal(wire[0].payload.length, 3);
  assert.deepEqual(
    wire[0].properties.map((property) => property.type),
    [4n, 0x10n, 0x3800n, 0x3802n, 0x3804n],
  );
  assert.equal(media[0].groupId, 9n);
  assert.equal(media[0].objectId, 3n);
  assert.equal(media[0].captureTimestampUs, 10);
  assert.equal(media[0].encodeTimestampUs, 20);
  assert.ok(media[0].sendTimestampUs > 30);
  assert.equal(media[0].durationUs, 40);
  assert.deepEqual(media[0].payload, new Uint8Array([4, 5, 6]));
});

for (const kind of ["range", "unfiltered"]) {
  test(`public requestFetch ${kind} routes pending objects without subscription`, async () => {
    const requests = [],
      output = [],
      conn = connection();
    conn.transport = {
      datagrams: {
        readable: new ReadableStream({
          start(c) {
            c.close();
          },
        }),
      },
      incomingUnidirectionalStreams: new ReadableStream({
        start(c) {
          c.close();
        },
      }),
      createBidirectionalStream: async () => ({
        writable: new WritableStream({
          write(bytes) {
            const decoder = new ControlDecoder();
            requests.push(...decoder.push(bytes).map(decodeStandardControl));
          },
        }),
        readable: response({
          kind: "request-ok",
          parameters: [],
          properties: [],
        }),
      }),
    };
    const subscriber = new BrowserSubscriber(conn, {
      onOpaqueObject: (value) => output.push(value),
    });
    const fetch = {
      track,
      ...(kind === "range"
        ? {
            filter: {
              kind: "group-range",
              start: { groupId: 0n, objectId: 0n },
              endGroupDelta: 2n,
            },
          }
        : {}),
    };
    const id = await subscriber.requestFetch(fetch, 17n);
    assert.deepEqual(requests[0].fetch, { track });
    if (fetch.filter)
      assert.ok(
        requests[0].parameters.some((p) => p.type === 33n && p.value.kind === "group-range"),
      );
    const encoder = new FetchEncoder(BigInt(id));
    await subscriber.readStream(
      new ReadableStream({
        start(c) {
          c.enqueue(concatBytes(encoder.encodeHeader(), encoder.encodeObject(opaque())));
          c.close();
        },
      }),
    );
    assert.equal(output[0].trackAlias, 17n);
    assert.equal(output[0].fetchRequestId, BigInt(id));
    assert.equal(subscriber.pendingFetches.size, 0);
    subscriber.close();
  });
}

test("opaque publisher rejects reopening a group/subgroup but permits a new subgroup", async () => {
  const conn = connection();
  let streams = 0;
  conn.transport = {
    createBidirectionalStream: async () => ({
      writable: new WritableStream(),
      readable: response({ kind: "request-ok", parameters: [] }),
    }),
    createUnidirectionalStream: async () => {
      streams++;
      return new WritableStream();
    },
  };
  const publisher = new BrowserPublisher(conn);
  await publisher.sendOpaque(track, opaque());
  await assert.rejects(publisher.sendOpaque(track, opaque(1n)), /subgroup already sent/);
  await publisher.sendOpaque(track, { ...opaque(1n), subgroupId: 1n });
  assert.equal(streams, 2);
});

for (const reset of [false, true]) {
  test(`standard control ${reset ? "reset" : "FIN"} closes transport and releases reader`, async () => {
    const oldWindow = globalThis.window,
      oldTransport = globalThis.WebTransport;
    let control,
      closed = 0;
    const stream = new ReadableStream({
      start(c) {
        control = c;
        c.enqueue(encodeStandardControl({ kind: "setup", options: [] }));
      },
    });
    globalThis.window = { WebTransport: true };
    globalThis.WebTransport = class {
      protocol = "moqt-23";
      ready = Promise.resolve();
      closed = new Promise(() => {});
      incomingUnidirectionalStreams = new ReadableStream({
        start(c) {
          c.enqueue(stream);
        },
      });
      createUnidirectionalStream = async () => new WritableStream();
      close() {
        closed++;
      }
    };
    try {
      const conn = new BrowserMediaConnection(session, "publisher");
      await conn.ready;
      if (reset) control.error(new Error("control reset"));
      else control.close();
      await delay(5);
      assert.equal(conn.isClosed, true);
      assert.equal(closed, 1);
      assert.equal(stream.locked, false);
    } finally {
      globalThis.window = oldWindow;
      globalThis.WebTransport = oldTransport;
    }
  });
}

test("requestFetch descending encodes GROUP_ORDER and routes group deltas", async () => {
  const requests = [],
    output = [],
    conn = connection();
  conn.transport = {
    datagrams: {
      readable: new ReadableStream({
        start(c) {
          c.close();
        },
      }),
    },
    incomingUnidirectionalStreams: new ReadableStream({
      start(c) {
        c.close();
      },
    }),
    createBidirectionalStream: async () => ({
      writable: new WritableStream({
        write(bytes) {
          const decoder = new ControlDecoder();
          requests.push(...decoder.push(bytes).map(decodeStandardControl));
        },
      }),
      readable: response({
        kind: "request-ok",
        parameters: [],
        properties: [],
      }),
    }),
  };
  const subscriber = new BrowserSubscriber(conn, {
    onOpaqueObject: (object) => output.push(object.groupId),
  });
  const id = await subscriber.requestFetch(
    {
      track,
    },
    0n,
    "descending",
  );
  assert.deepEqual(requests[0].parameters, [{ type: 34n, value: 2 }]);
  const encoder = new FetchEncoder(BigInt(id), "descending");
  const bytes = concatBytes(
    encoder.encodeHeader(),
    encoder.encodeObject({ ...opaque(), groupId: 9n }),
    encoder.encodeObject({ ...opaque(), groupId: 6n }),
  );
  await subscriber.readStream(
    new ReadableStream({
      start(c) {
        c.enqueue(bytes);
        c.close();
      },
    }),
  );
  assert.deepEqual(output, [9n, 6n]);
});

test("large transport chunk of tiny subgroup records does not exceed per-push item cap", async () => {
  const encoder = new SubgroupEncoder({
    trackAlias: 0n,
    groupId: 1n,
    subgroupMode: "zero",
    priority: 32,
    properties: false,
    endOfGroup: false,
    firstObject: false,
  });
  const parts = [encoder.encodeHeader()];
  for (let id = 0n; id < 6000n; id++)
    parts.push(encoder.encodeObject({ ...opaque(id), payload: new Uint8Array(0) }));
  let count = 0;
  const subscriber = new BrowserSubscriber(connection(), {
    onOpaqueObject() {
      count++;
    },
  });
  subscriber.alias = 0;
  subscriber.opaque = true;
  await subscriber.readStream(
    new ReadableStream({
      start(c) {
        c.enqueue(concatBytes(...parts));
        c.close();
      },
    }),
  );
  assert.equal(count, 6000);
});

for (const role of ["publish", "subscribe"]) {
  test(`standard ${role} ACK keeps both request halves alive for media`, async () => {
    let cancelled = 0,
      finished = 0;
    const ack =
      role === "publish"
        ? { kind: "request-ok", parameters: [] }
        : {
            kind: "subscribe-ok",
            trackAlias: 0n,
            parameters: [],
            properties: [],
          };
    const readable = new ReadableStream({
      start(c) {
        c.enqueue(encodeStandardControl(ack));
      },
      cancel() {
        cancelled++;
      },
    });
    const conn = connection(),
      frames = [];
    conn.transport = {
      createBidirectionalStream: async () => ({
        readable,
        writable: new WritableStream({
          close() {
            finished++;
          },
        }),
      }),
      createUnidirectionalStream: async () =>
        new WritableStream({
          write(bytes) {
            frames.push(bytes);
          },
        }),
      datagrams: {
        readable: new ReadableStream({
          start(c) {
            c.close();
          },
        }),
      },
      incomingUnidirectionalStreams: new ReadableStream({
        start(c) {
          c.close();
        },
      }),
    };
    const endpoint = role === "publish" ? new BrowserPublisher(conn) : new BrowserSubscriber(conn);
    if (role === "publish") await endpoint.sendOpaque(track, opaque());
    else await endpoint.subscribeOpaqueTrack(track);
    await delay(5);
    assert.equal(cancelled, 0);
    assert.equal(finished, 0);
    assert.equal(readable.locked, true);
    if (role === "publish") assert.equal(frames.length, 1);
    await endpoint.close();
    await delay(5);
    assert.equal(cancelled, 1);
    assert.equal(readable.locked, false);
  });
}

test("draft-23 subscribe requests initial fill and reserves routing only for existing history", async () => {
  for (const hasHistory of [false, true]) {
    const conn = connection(),
      requests = [],
      output = [];
    conn.transport = {
      createBidirectionalStream: async () => ({
        writable: new WritableStream({
          write(frame) {
            const decoder = new ControlDecoder();
            requests.push(decodeStandardControl(decoder.push(frame)[0]));
          },
        }),
        readable: response({
          kind: "subscribe-ok",
          trackAlias: 7n,
          parameters: hasHistory ? [{ type: 9n, value: { groupId: 1n, objectId: 0n } }] : [],
          properties: [],
        }),
      }),
    };
    const subscriber = new BrowserSubscriber(conn, {
      onOpaqueObject: (value) => output.push(value),
    });
    subscriber.startReaders = () => {};
    await subscriber.subscribeOpaqueTrack(track);
    assert.deepEqual(requests[0].parameters, [
      { type: 33n, value: { kind: "next-object" } },
      {
        type: 35n,
        value: [
          { type: 33n, value: { kind: "none" } },
          { type: 34n, value: 1 },
        ],
      },
    ]);
    assert.equal(subscriber.pendingFetches.has(0n), hasHistory);
    if (hasHistory) {
      const encoder = new FetchEncoder(0n);
      await subscriber.readStream(
        new ReadableStream({
          start(c) {
            c.enqueue(concatBytes(encoder.encodeHeader(), encoder.encodeObject(opaque())));
            c.close();
          },
        }),
      );
      assert.equal(output[0].trackAlias, 7n);
      assert.equal(output[0].fetchRequestId, 0n);
      assert.equal(subscriber.pendingFetches.size, 0);
    }
    subscriber.close();
  }
});

test("FETCH stream dispatch accepts a fragmented nonminimal vi64 type", async () => {
  const output = [],
    subscriber = new BrowserSubscriber(connection(), {
      onOpaqueObject: (value) => output.push(value),
    });
  subscriber.pendingFetches.set(8n, { alias: 7n, active: false });
  const encoder = new FetchEncoder(8n);
  const bytes = concatBytes(new Uint8Array([0x80, 5, 8]), encoder.encodeObject(opaque()));
  await subscriber.readStream(
    new ReadableStream({
      start(c) {
        for (const byte of bytes) c.enqueue(new Uint8Array([byte]));
        c.close();
      },
    }),
  );
  assert.equal(output[0].trackAlias, 7n);
  assert.equal(subscriber.pendingFetches.size, 0);
});
