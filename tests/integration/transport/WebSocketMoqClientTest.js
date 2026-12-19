"use strict";
const {test} = require("node:test");
const assert = require("node:assert/strict");
const m = require("./WebSocketMoqClient.js");
const hex = value => Buffer.from(value).toString("hex");
const fromHex = value => new Uint8Array(Buffer.from(value.replaceAll(" ", ""), "hex"));
const text = value => new TextEncoder().encode(value);

test("QUIC varints retain 62 bits while envelopes restrict integers to 53 bits", () => {
  for (const [value, encoded] of [[0n,"00"],[63n,"3f"],[64n,"4040"],[16383n,"7fff"],
      [16384n,"80004000"],[1n<<30n,"c000000040000000"],[m.MAX_VARINT,"c01fffffffffffff"]]) {
    assert.equal(hex(m.encodeVarint(value)), encoded);
    assert.equal(m.decodeVarint(fromHex(encoded)).value, value);
  }
  assert.equal(m.decodeVarint(fromHex("c000000000000000")).value, 0n);
  assert.equal(m.decodeVarint(fromHex("ffffffffffffffff")).value,(1n<<62n)-1n);
  assert.equal(hex(m.encodeVarint((1n<<62n)-1n)),"ffffffffffffffff");
  for (const value of [-1n,1n<<62n,1]) assert.throws(() => m.encodeVarint(value));
  for (const value of ["","40","800000","c0000000000000"])
    assert.throws(() => m.decodeVarint(fromHex(value)));
  assert.throws(() => m.encodeEnvelope(8,{streamId:1n<<53n}));
  assert.throws(() => m.encodeEnvelope(4,{streamId:0n,reason:1n<<53n}));
});

test("new six wire values and malformed frames", () => {
  for (const [type, fields, expected] of [[1,{timestamp:0n},"0100"],[2,{timestamp:64n},"024040"],[8,{streamId:0n},"0800"],
      [9,{streamId:2n,payload:text("a")},"090261"],[4,{streamId:0n,reason:255n},"040040ff"],
      [48,{payload:text("a")},"3061"]]) {
    assert.equal(hex(m.encodeEnvelope(type, fields)),expected);
    assert.equal(m.decodeEnvelope(fromHex(expected)).type,type);
  }
  for (const value of ["","00","03","05","06","0a","01","02","010000","0240","01c020000000000000","08","0840","04","0400","040000ff","30",
      "08c020000000000000","0400c020000000000000"])
    assert.throws(() => m.decodeEnvelope(fromHex(value)), value);
  for (const [type,fields] of [[1,{streamId:0n}],[2,{payload:text("a")}],[8,{streamId:0n,reason:0n}],
      [4,{streamId:0n,reason:0n,payload:text("a")}],[48,{streamId:0n,payload:text("a")}]])
    assert.throws(() => m.encodeEnvelope(type,fields));
});

test("receive capacity is distinct from 16 KiB send chunks", () => {
  const payload = new Uint8Array(40000);
  assert.equal(m.encodeEnvelope(8,{streamId:0n,payload}).length,40002);
  assert.equal(m.decodeEnvelope(m.encodeEnvelope(8,{streamId:0n,payload})).payload.length,40000);
  assert.throws(() => m.encodeEnvelope(8,{streamId:0n,payload:new Uint8Array(m.MAX_MESSAGE)}));
});

function transport() {
  const socket = {readyState:1,bufferedAmount:0,sent:[],send(data){this.sent.push(data);},close(){this.readyState=3;}};
  return new m.WebSocketTransport(socket);
}

test("independent ID classes, STREAM chunks and BIDI half close", async () => {
  const t=transport();
  const a=await t.openStream(false,text("first")),b=await t.openStream(false),c=await t.openStream(true,new Uint8Array(17000));
  assert.deepEqual([a.id,b.id,c.id],[0n,4n,2n]);
  assert.deepEqual(t.socket.sent.map(x=>m.decodeEnvelope(x).type),[8,8,8,8]);
  assert.ok(t.socket.sent.every(x=>x.length<=16384));
  t.receive(m.encodeEnvelope(9,{streamId:0n,payload:text("response")}));
  assert.ok(t.streams.has(0n));
  await t.sendStream(0n,text("tail"),true);
  assert.ok(!t.streams.has(0n));
  assert.throws(()=>t.receive(m.encodeEnvelope(8,{streamId:0n})));
  await t.sendStream(2n,new Uint8Array(),true);
  assert.equal((await t.openStream(true)).id,6n);
});

test("first STREAM FIN, gaps and direction validation", async () => {
  const t=transport(),events=[];t.on(e=>events.push(e));
  t.receive(m.encodeEnvelope(9,{streamId:11n,payload:text("one-shot")}));
  assert.deepEqual(events.map(e=>e.kind),["stream","data"]);
  assert.equal(events[1].end,true);assert.equal(t.streams.size,0);
  assert.throws(()=>t.receive(m.encodeEnvelope(4,{streamId:3n,reason:0n})));
  assert.throws(()=>t.receive(m.encodeEnvelope(8,{streamId:3n})));
  t.receive(m.encodeEnvelope(9,{streamId:1n}));
  assert.ok(t.streams.has(1n));
  assert.throws(()=>t.receive(m.encodeEnvelope(8,{streamId:1n})));
  await t.sendStream(1n,text("reply"),true);
  const uni=await t.openStream(true);
  assert.throws(()=>t.receive(m.encodeEnvelope(8,{streamId:uni.id,payload:text("wrong")})));
});

test("pending cancellation consumes no ID and receive cancellation drops payload", async () => {
  const t=transport(),abort=new AbortController();abort.abort();
  await assert.rejects(t.openStream(false,text("cancel"),abort.signal));
  assert.equal(t.socket.sent.length,0);assert.equal((await t.openStream(false)).id,0n);
  let reset; const events=[];
  t.on(e=>{events.push(e.kind);if(e.kind==="stream") reset=t.resetStream(e.stream.id);});
  t.receive(m.encodeEnvelope(8,{streamId:3n,payload:text("drop")}));
  await reset;assert.deepEqual(events,["stream","reset"]);
});

test("capacity refusal advances only peer class and cannot reopen refused IDs", async () => {
  const t=transport();for(let i=0;i<256;++i) await t.openStream(false);
  t.receive(m.encodeEnvelope(8,{streamId:3n,payload:text("drop")}));await t.writeChain;
  assert.deepEqual(m.decodeEnvelope(t.socket.sent.at(-1)),{type:4,streamId:3n,reason:1n});
  assert.deepEqual(t.nextRemote,[1n,7n]);
  assert.throws(()=>t.receive(m.encodeEnvelope(8,{streamId:3n})));
  t.receive(m.encodeEnvelope(8,{streamId:11n}));await t.writeChain;
  assert.deepEqual(t.nextRemote,[1n,15n]);
});

test("connection keepalive carries timestamps and stops without a PONG deadline", async () => {
  const t=transport();t.startKeepalive(5);
  await new Promise(resolve=>setTimeout(resolve,20));await t.writeChain;
  assert.ok(t.socket.sent.length>0);assert.ok(t.socket.sent.every(x=>m.decodeEnvelope(x).type===1));
  const count=t.socket.sent.length;t.receive(m.encodeEnvelope(2,{timestamp:0n}));assert.equal(t.socket.sent.length,count);
  t.receive(m.encodeEnvelope(1,{timestamp:m.MAX_VARINT}));await t.writeChain;
  assert.deepEqual(m.decodeEnvelope(t.socket.sent.at(-1)),{type:2,timestamp:m.MAX_VARINT});
  t.didClose(1000);assert.equal(t.pingTimer,null);assert.equal(t.streams.size,0);assert.equal(t.pendingPing,null);
});

test("timestamp bounds and non-minimal encoding", () => {
  for(const type of [1,2]) {
    for(const timestamp of [0n,63n,64n,16383n,16384n,1n<<30n,m.MAX_VARINT])
      assert.deepEqual(m.decodeEnvelope(m.encodeEnvelope(type,{timestamp})),{type,timestamp});
    for(const timestamp of [-1n,1n<<53n,1,undefined])assert.throws(()=>m.encodeEnvelope(type,{timestamp}));
  }
  assert.deepEqual(m.decodeEnvelope(fromHex("0280000001")),{type:2,timestamp:1n});
});

test("RTT uses actual send time, ignores unknown and duplicate PONGs", async context => {
  let now=1;context.mock.method(performance,"now",()=>now);
  const t=transport(),events=[];t.on(event=>events.push(event));
  let release;t.writeChain=new Promise(resolve=>{release=resolve;});
  const pending=t.sendPing();now=100;release();await pending;
  const ping=m.decodeEnvelope(t.socket.sent[0]);assert.equal(ping.timestamp,100000n);
  now=125;t.receive(m.encodeEnvelope(2,{timestamp:1n}));assert.equal(events.length,0);
  t.receive(m.encodeEnvelope(2,{timestamp:ping.timestamp}));
  assert.deepEqual(events,[{kind:"rtt",timestamp:100000n,rttMs:25}]);
  t.receive(m.encodeEnvelope(2,{timestamp:ping.timestamp}));assert.equal(events.length,1);
  now=200;await t.sendPing();now=300;await t.sendPing();
  t.receive(m.encodeEnvelope(2,{timestamp:200000n}));assert.equal(events.length,1);
  t.didClose(1000);assert.equal(t.pendingPing,null);
});

test("byte queue limits and connection cleanup", async () => {
  const t = transport();
  await assert.rejects(t.openStream(false, new Uint8Array(256 * 1024 + 1)));
  const stream = await t.openStream(false); const seen = []; t.on(event => seen.push(event));
  t.didClose(1006);
  assert.equal(t.streams.size, 0); assert.equal(seen[0].kind, "closed");
  await assert.rejects(t.sendStream(stream.id, text("late")));
});

test("draft-22 vi64 retains all 64 bits independently of the envelope codec", () => {
  for (const [number, encoded] of [[127n, "7f"], [128n, "8080"], [16384n, "c04000"],
      [(1n << 64n) - 1n, "ffffffffffffffffff"]]) {
    assert.equal(hex(m.vi64(number)), encoded);
    const message = m.control(m.MoqType.SUBSCRIBE_OK, m.concat(m.vi64(number), Uint8Array.of(0)));
    assert.equal(new m.MessageParser().push(message, true)[0].trackAlias, number);
  }
  assert.throws(() => m.vi64(1n << 64n));
  assert.throws(() => new m.MessageParser().push(fromHex("04000180"), true));
});

test("concurrent subscriptions resolve by stream when replies are reversed", async () => {
  const client = new m.Client();
  client.state = "READY";
  client.transport = transport();
  client.transport.on(event => client.handleTransport(event));
  const first = client.subscribe({namespace: ["live"], name: "audio"});
  const second = client.subscribe({namespace: ["live"], name: "video"});
  await new Promise(resolve => setImmediate(resolve));
  for (const [streamId, alias] of [[4n, 12], [0n, 11]]) {
    const payload = m.control(m.MoqType.SUBSCRIBE_OK, Uint8Array.of(alias, 0));
    client.transport.receive(m.encodeEnvelope(m.Type.STREAM, {streamId, payload}));
  }
  assert.deepEqual((await Promise.all([first, second])).map(r => [r.requestId, r.trackAlias]), [[0n, 11n], [2n, 12n]]);
  assert.equal(client.pending.size, 0);
});

test("draft-22 SETUP uses vi64 options and fixed-u16 control framing", () => {
  assert.equal(hex(m.setup()), "af00000380b003");
  const encoded = m.setup();
  const parser = new m.MessageParser(); const values = [];
  for (const byte of encoded) values.push(...parser.push(Uint8Array.of(byte)));
  assert.equal(values.length, 1); assert.equal(values[0].params.get(0xb0n), 3n);
  assert.equal(parser.buffer.length, 0);
});

test("control parser parses stream-scoped responses without request IDs", () => {
  const payload = m.concat(m.vi64(65n), Uint8Array.of(0));
  const encoded = m.control(m.MoqType.SUBSCRIBE_OK, payload);
  const parser = new m.MessageParser(); const results = parser.push(m.concat(encoded, encoded));
  assert.equal(results.length, 2); assert.equal(results[0].requestId, undefined); assert.equal(results[0].trackAlias, 65n);
  assert.throws(() => new m.MessageParser().push(encoded.subarray(0, encoded.length - 1), true));
});

test("BIDI v3 uses QUIC-varint length instead of control u16", () => {
  const openOk = m.biz(m.MoqType.BIZ_OPEN_OK);
  assert.equal(hex(openOk), "406100");
  const encoded = m.biz(m.MoqType.BIZ_DATA, m.concat(fromHex("01610162"), text("hello")));
  const parser = new m.MessageParser(true); const values = [];
  for (const byte of encoded) values.push(...parser.push(Uint8Array.of(byte)));
  assert.equal(values[0].from, "a"); assert.equal(values[0].to, "b"); assert.equal(hex(values[0].payload), hex(text("hello")));
  assert.throws(() => new m.MessageParser(true).push(fromHex("40610100")));
});

test("Subgroup and Fetch object parsing survives arbitrary WebSocket boundaries", () => {
  const data = m.subgroup({trackAlias: 65n, group: 7n, subgroup: 2n, object: 3n, payload: text("abc")});
  assert.equal(hex(data), "14410702800303616263");
  const parser = new m.ObjectParser(); const values = [];
  for (const byte of data) values.push(...parser.push(Uint8Array.of(byte)));
  parser.push(new Uint8Array(), true);
  assert.equal(values.length, 1); assert.equal(values[0].trackAlias, 65n); assert.equal(values[0].object, 3n);
  assert.equal(hex(values[0].payload), "616263");
  const fetch = new m.ObjectParser().push(fromHex("05021f0702038003616263"), true);
  assert.equal(fetch[0].requestId, 2n); assert.equal(fetch[0].object, 3n); assert.equal(hex(fetch[0].payload), "616263");
  assert.throws(() => new m.ObjectParser().push(data.subarray(0, data.length - 1), true));
});

test("object delta increments and datagram ID-zero encoding match existing codec", () => {
  const first = m.subgroup({trackAlias: 1n, object: 4n, payload: text("a")});
  const objects = new m.ObjectParser().push(m.concat(first, fromHex("000162")), true);
  assert.deepEqual(objects.map(value => value.object), [4n, 5n]);
  const data = m.datagram({trackAlias: 65n, group: 7n, object: 0n, payload: text("abc")});
  assert.equal(hex(data), "04410780616263");
  const decoded = m.parseDatagram(data);
  assert.equal(decoded.object, 0n); assert.equal(decoded.trackAlias, 65n); assert.equal(hex(decoded.payload), "616263");
});

test("MoQ adapter rejects business during SETUP and only SETUP makes READY", () => {
  const c = new m.Client(); c.state = "WAIT_SETUP"; c.controlStreamId = 2n;
  assert.throws(() => c.handleTransport({kind: "stream", stream: {id: 1n, uni: false}}));
  assert.throws(() => c.handleTransport({kind: "datagram", payload: Uint8Array.of(1)}));
  assert.throws(() => c.handleControl({type: m.MoqType.SUBSCRIBE_OK}));
  const stream = {id: 3n, uni: true};
  c.handleTransport({kind: "stream", stream});
  c.handleControl({type: m.MoqType.SETUP, params: new Map([[0xb0n, 3n]])}, stream);
  assert.equal(c.state, "READY"); assert.equal(c.bidiVersion, 3n);
  assert.throws(() => c.handleControl({type: m.MoqType.SETUP}));
});

test("Client connects through standard WebSocket events and accepts split SETUP", async () => {
  class Socket {
    constructor(url, protocol) {
      this.protocol = protocol; this.readyState = 0; this.bufferedAmount = 0;
      queueMicrotask(() => { this.readyState = 1; this.onopen(); });
    }
    send(data) {
      const envelope = m.decodeEnvelope(data);
      if (envelope.type === m.Type.STREAM) {
        assert.equal(envelope.streamId, 2n);
        assert.equal(hex(envelope.payload), hex(m.setup()));
        const response = m.setup();
        for (const byte of response) queueMicrotask(() => this.onmessage({data: m.encodeEnvelope(8, {streamId: 3n, payload: Uint8Array.of(byte)}).buffer}));
      }
    }
    close(code) { this.readyState = 3; queueMicrotask(() => this.onclose({code})); }
  }
  const client = new m.Client();
  await client.connect("ws://example.invalid/moq", {WebSocketClass: Socket});
  assert.equal(client.state, "READY"); assert.equal(client.socket.binaryType, "arraybuffer");
  client.close(); await new Promise(resolve => setImmediate(resolve));
  assert.equal(client.state, "CLOSED"); assert.equal(client.transport.streams.size, 0);
});

test("native QUIC test shim waits for handshake and preserves fragmented stdio envelopes", async () => {
  const {nativeWebSocketClass} = require("./WebSocketMoqClientTest.Native.js");
  const fixture = "process.stdout.write(Buffer.alloc(4)); process.stdin.on('data', data => { for (const byte of data) process.stdout.write(Buffer.from([byte])); });";
  const NativeSocket = nativeWebSocketClass([process.execPath, "-e", fixture]);
  const socket = new NativeSocket("unused", m.SUBPROTOCOL);
  await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
  assert.equal(socket.readyState, 1);
  const payload = m.encodeEnvelope(8, {streamId: 65n, payload: text("raw MoQ bytes")});
  const received = new Promise(resolve => { socket.onmessage = resolve; });
  socket.send(payload);
  assert.equal(hex(new Uint8Array((await received).data)), hex(payload));
  const closed = new Promise(resolve => { socket.onclose = resolve; }); socket.close(1000);
  assert.equal((await closed).code, 1000); assert.equal(socket.readyState, 3);
});

test("native QUIC test shim rejects a duplicated handshake notification", async () => {
  const {nativeWebSocketClass} = require("./WebSocketMoqClientTest.Native.js");
  const fixture = "process.stdout.write(Buffer.alloc(8)); process.stdin.resume();";
  const NativeSocket = nativeWebSocketClass([process.execPath, "-e", fixture]);
  const socket = new NativeSocket("unused", m.SUBPROTOCOL);
  let errors = 0; socket.onerror = () => { ++errors; };
  const closed = new Promise(resolve => { socket.onclose = resolve; });
  assert.equal((await closed).code, 4001); assert.equal(errors, 1);
});
