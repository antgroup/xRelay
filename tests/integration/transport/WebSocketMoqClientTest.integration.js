"use strict";
// Standalone integration runner. JSON configuration arrives on stdin. Requires Node with the standard WebSocket API.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const crypto = require("node:crypto");
const {Client, MoqType, Type, concat, encodeEnvelope, vi64, subgroup} = require("./WebSocketMoqClient.js");
const {nativeWebSocketClass} = require("./WebSocketMoqClientTest.Native.js");
const sha = data => crypto.createHash("sha256").update(data).digest("hex");
const config = JSON.parse(fs.readFileSync(0, "utf8"));
const clients = [];
const pendingHandlers = new Set();
const errors = [];
function runHandler(operation) {
  const pending = operation.catch(error => { errors.push(error); }).finally(() => pendingHandlers.delete(pending));
  pendingHandlers.add(pending);
}
function expect(client, predicate) {
  const pending = client.waitFor(predicate);
  // Keep rejection observed if an earlier send fails before this await.
  pending.catch(() => {});
  return pending;
}
async function check(name, operation) {
  const start = Date.now();
  const details = await operation();
  if (errors.length) throw errors[0];
  process.stdout.write(JSON.stringify({test: name, status: "PASS", milliseconds: Date.now() - start, ...details}) + "\n");
}
function connectionOptions(endpoint) {
  if (!endpoint.transport || endpoint.transport === "websocket") return {};
  if (endpoint.transport !== "quic") throw new Error("unsupported client transport");
  return {WebSocketClass: nativeWebSocketClass(endpoint.nativeCommand, endpoint.nativeLog)};
}
async function main() {
  if (typeof WebSocket === "undefined") throw new Error("Node 22+ with the standard WebSocket API is required");
  if (!Array.isArray(config.namespacePrefix) || config.namespacePrefix.length !== 3) throw new Error("namespacePrefix must be [tenant, app, room]");
  if (!config.publisher?.uid || !config.subscriber?.uid || config.publisher.uid === config.subscriber.uid) throw new Error("two distinct endpoint labels are required");
  const publisher = new Client(); const subscriber = new Client(); clients.push(publisher, subscriber);
  if (process.argv.includes("--trace")) {
    for (const [role, client] of [["publisher", publisher], ["subscriber", subscriber]]) client.on(event => {
      process.stdout.write(JSON.stringify({trace: role, kind: event.kind, type: event.type,
        streamId: (event.streamId ?? event.stream?.id)?.toString(), requestId: event.requestId?.toString(),
        objectKind: event.objectKind, group: event.group?.toString(), object: event.object?.toString(),
        bytes: event.payload?.length, code: event.code, errorCode: event.errorCode?.toString(), message: event.message}) + "\n");
    });
  }
  const fullTrack = {namespace: [...config.namespacePrefix, config.publisher.uid], name: config.trackName || "audio"};
  const namespaceTrack = {...fullTrack, name: config.namespaceTrackName || "video"};
  const recoveryTrack = {...fullTrack, name: "alias-recovery"};
  const mediaPayload = Uint8Array.from({length: 40000}, (_, index) => (index * 17 + 3) & 255);
  const fetchPayload = new TextEncoder().encode("WSS Fetch response from the publisher, not a Relay cache");
  const publishedAliases = new Map([[JSON.stringify(fullTrack), 41n], [JSON.stringify(namespaceTrack), 42n],
    [JSON.stringify(recoveryTrack), 43n]]);
  let namespaceAck = Promise.resolve();
  publisher.on(event => {
    if (event.kind === "control" && event.type === MoqType.SUBSCRIBE) {
      const alias = publishedAliases.get(JSON.stringify(event.track));
      if (alias === undefined) errors.push(new Error("unexpected upstream subscription"));
      else runHandler(publisher.acknowledgeSubscribe(event, alias));
    }
    if (event.kind === "control" && event.type === MoqType.FETCH) {
      if (JSON.stringify(event.track) !== JSON.stringify(fullTrack)) errors.push(new Error("Fetch reached the wrong track"));
      else runHandler(publisher.sendFetchResponse(event, {group: 12n, object: 0n}, [{group: 12n, object: 0n, payload: fetchPayload}]));
    }
    if (event.kind === "error") errors.push(new Error(event.message));
  });
  subscriber.on(event => {
    if (event.kind === "control" && event.type === MoqType.PUBLISH) {
      namespaceAck = subscriber.acknowledgePublish(event); runHandler(namespaceAck);
    }
    if (event.kind === "error") errors.push(new Error(event.message));
  });
  const cases = new Set(config.cases || ["media", "datagram", "namespace", "fetch", "bidi"]);
  for (const name of cases) if (!["media", "datagram", "namespace", "fetch", "bidi"].includes(name)) throw new Error("unknown integration case");
  const topology = [config.publisher, config.subscriber].map(endpoint => endpoint.transport || "websocket").join(" -> ");
  await check("standalone draft-22 SETUP (" + topology + ")", async () => {
    await publisher.connect(config.publisher.url || config.url, connectionOptions(config.publisher));
    await subscriber.connect(config.subscriber.url || config.url, connectionOptions(config.subscriber));
  });
  const websocketPublisher = !config.publisher.transport || config.publisher.transport === "websocket";
  if (websocketPublisher) {
    await check("WSS PING timestamp echo produces client RTT", async () => {
      const received = expect(publisher, event => event.kind === "rtt");
      await publisher.transport.sendPing();
      const sample = await received;
      assert.equal(typeof sample.timestamp, "bigint");
      assert(Number.isFinite(sample.rttMs) && sample.rttMs >= 0);
      assert.equal(publisher.transport.pendingPing, null);
      return {rttMs: sample.rttMs};
    });
  }
  if (websocketPublisher && cases.has("media") && cases.has("datagram")) {
    await check("Inbound subgroup resumes at the next Object after alias binding", async () => {
      const trackAlias = 43n, group = 31n;
      const firstObject = subgroup({trackAlias, group, payload: Uint8Array.of(11, 12)});
      // Both stream data and PUBLISH use the same ordered WebSocket connection.
      const stream = await publisher.transport.openStream(true, firstObject.subarray(0, -1));
      await publisher.publish(recoveryTrack, trackAlias);
      await subscriber.subscribe(recoveryTrack);

      // Actual Datagram delivery confirms that the alias and subscriber are active.
      const probe = expect(subscriber, event => event.kind === "datagram" && event.group === group);
      await publisher.sendObjectDatagram({trackAlias, group, payload: Uint8Array.of(21)});
      assert.deepEqual((await probe).payload, Uint8Array.of(21));

      const object = expect(subscriber, event => event.kind === "object" && event.objectKind === "subgroup" && event.group === group);
      const resumedPayload = Uint8Array.of(31, 32);
      const tail = concat(firstObject.subarray(-1), vi64(0n), vi64(BigInt(resumedPayload.length)), resumedPayload);
      await publisher.transport.sendStream(stream.id, tail, true);
      const resumed = await object;
      assert.equal(resumed.object, 1n);
      assert.deepEqual(resumed.payload, resumedPayload);
    });
  }
  if (cases.has("media") || cases.has("datagram") || cases.has("fetch")) {
    await check("PUBLISH and SUBSCRIBE control exchange", async () => {
      await publisher.publish(fullTrack, 41n); const response = await subscriber.subscribe(fullTrack);
      assert.equal(typeof response.trackAlias, "bigint");
    });
  }
  if (cases.has("media")) await check("fragmented 40000-byte UNI Object arrives byte-for-byte", async () => {
    const received = expect(subscriber, event => event.kind === "object" && event.objectKind === "subgroup" && event.group === 7n);
    await publisher.sendObject({trackAlias: 41n, group: 7n, payload: mediaPayload});
    const object = await received; assert.equal(sha(object.payload), sha(mediaPayload)); assert.equal(object.payload.length, mediaPayload.length);
  });
  if (cases.has("datagram")) await check("MoQ Datagram alias rewrite preserves payload", async () => {
    const payload = mediaPayload.slice(0, 73);
    const received = expect(subscriber, event => event.kind === "datagram" && event.group === 8n);
    await publisher.sendObjectDatagram({trackAlias: 41n, group: 8n, payload});
    assert.equal(sha((await received).payload), sha(payload));
  });
  if (cases.has("media")) await check("one STREAM message above 16 KiB preserves a complete Object", async () => {
    const received = expect(subscriber, event => event.kind === "object" && event.objectKind === "subgroup" && event.group === 30n);
    const stream = await publisher.transport.openStream(true);
    const message = encodeEnvelope(Type.STREAM_FIN, {streamId: stream.id,
      payload: subgroup({trackAlias: 41n, group: 30n, payload: mediaPayload})});
    assert(message.length > 16384);
    await publisher.transport.writable();
    publisher.transport.socket.send(message);
    stream.sentFin = true; publisher.transport.collect(stream);
    const object = await received;
    assert.equal(object.payload.length, mediaPayload.length);
    assert.equal(sha(object.payload), sha(mediaPayload));
    return {messageBytes: message.length, payloadBytes: object.payload.length};
  });
  if (cases.has("namespace")) await check("Namespace subscription fans out a new Track and its Object", async () => {
    await subscriber.subscribeNamespace(config.namespacePrefix);
    const discovered = expect(subscriber, event => event.kind === "control" && event.type === MoqType.NAMESPACE);
    await publisher.publishNamespace(fullTrack.namespace);
    assert.deepEqual((await discovered).suffix, [config.publisher.uid]);
    await subscriber.subscribeTracks(config.namespacePrefix);
    const announced = expect(subscriber, event => event.kind === "control" && event.type === MoqType.PUBLISH && event.track.name === namespaceTrack.name);
    await publisher.publish(namespaceTrack, 42n); const announcement = await announced; await namespaceAck;
    let receivedObject;
    const received = expect(subscriber, event => {
      if (event.kind !== "object" || event.objectKind !== "subgroup" || event.trackAlias !== announcement.trackAlias || event.group < 9n || event.group >= 29n) return false;
      receivedObject = event; return true;
    });
    const payload = mediaPayload.slice(0, 219);
    // REQUEST_OK queued on the subscriber is not a cross-connection barrier.
    // Model a bounded live publisher: groups advance every 25 ms until delivery.
    // Only an actual matching object proves the Relay has activated forwarding.
    let sentGroups = 0;
    for (; sentGroups < 20 && !receivedObject;) {
      const group = 9n + BigInt(sentGroups++);
      await publisher.sendObject({trackAlias: 42n, group, payload});
      if (!receivedObject) {
        let timer;
        try { await Promise.race([received, new Promise(resolve => { timer = setTimeout(resolve, 25); })]); }
        finally { clearTimeout(timer); }
      }
    }
    const object = await received; assert.equal(sha(object.payload), sha(payload));
    return {sentGroups, receivedGroup: object.group.toString(), receivedBytes: object.payload.length};
  });
  if (cases.has("fetch")) await check("Standalone Fetch routes to publisher and ends after complete bytes", async () => {
    const expectedRequest = subscriber.nextRequestId;
    let responseStream;
    const received = expect(subscriber, event => {
      if (event.kind !== "object" || event.objectKind !== "fetch" || event.requestId !== expectedRequest) return false;
      responseStream = event.streamId; return true;
    });
    const finished = expect(subscriber, event => event.kind === "fin" && event.streamId === responseStream);
    const response = await subscriber.fetch(fullTrack, {group: 12n, object: 0n}, {group: 12n, object: 1n});
    const object = await received; assert.equal(object.requestId, response.requestId); assert.equal(sha(object.payload), sha(fetchPayload));
    const fin = await finished; assert.equal(fin.streamId, object.streamId);
  });
  if (cases.has("bidi")) await check("independent BIDI v3 channels deliver in both directions", async () => {
    const channel = config.channelName || "datachannel";
    const pubOpen = expect(publisher, event => event.kind === "biz" && event.type === MoqType.BIZ_OPEN_OK);
    const pubStream = await publisher.openBidi({...fullTrack, name: channel}); await pubOpen;
    const subOpen = expect(subscriber, event => event.kind === "biz" && event.type === MoqType.BIZ_OPEN_OK);
    const subStream = await subscriber.openBidi({namespace: [...config.namespacePrefix, config.subscriber.uid], name: channel}); await subOpen;
    const payload = mediaPayload.slice(0, 19000);
    const atSubscriber = expect(subscriber, event => event.kind === "biz" && event.type === MoqType.BIZ_DATA);
    await publisher.sendBidi(pubStream, "", config.subscriber.uid, payload);
    const first = await atSubscriber; assert.equal(first.from, config.publisher.uid); assert.equal(sha(first.payload), sha(payload));
    const atPublisher = expect(publisher, event => event.kind === "biz" && event.type === MoqType.BIZ_DATA);
    await subscriber.sendBidi(subStream, "", config.publisher.uid, payload);
    const second = await atPublisher; assert.equal(second.from, config.subscriber.uid); assert.equal(sha(second.payload), sha(payload));
    await publisher.transport.resetStream(pubStream); await subscriber.transport.resetStream(subStream);
  });
  await Promise.all(pendingHandlers);
  if (errors.length) throw errors[0];
  if (websocketPublisher) await check("One publisher control-stream FIN triggers Relay WebSocket close", async () => {
    const closed = expect(publisher, event => event.kind === "closed");
    // Suppress the client's automatic close on a peer control-stream FIN or RESET.
    // Only a WebSocket close from the Relay can satisfy this check.
    const close = publisher.close;
    publisher.close = () => {};
    publisher.transport.stopKeepalive();
    try {
      await publisher.transport.sendStream(publisher.controlStreamId, new Uint8Array(), true);
      const event = await closed;
      assert.equal(event.code, 1000);
      return {closeCode: event.code};
    } finally {
      publisher.close = close;
    }
  });
}
main().catch(error => {
  // Keep failures concise without dumping complete server control payloads.
  process.stderr.write(JSON.stringify({status: "FAIL", error: error.message}) + "\n"); process.exitCode = 1;
}).finally(async () => {
  const closed = clients.filter(client => client.state !== "CLOSED" && client.state !== "NEW").map(client => {
    const pending = client.waitFor(event => event.kind === "closed", 2000).catch(() => {}); client.close(); return pending;
  });
  await Promise.all(closed);
});
