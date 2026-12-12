/* Draft-22 browser/Node test client. MoQ uses vi64. The WebSocket
 * envelope and the negotiated BIDI v3 extension use QUIC varints. */
(function (root, factory) {
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.WebSocketMoq = api;
})(globalThis, function () {
  "use strict";
  const SUBPROTOCOL = "xlink-moq22-wss-v1";
  const VERSION = 22n;
  const MAX_VARINT = (1n << 53n) - 1n;
  const MAX_QUIC_VARINT = (1n << 62n) - 1n;
  const MAX_MESSAGE = 1024 * 1024;
  const STREAM_CHUNK = 16384;
  const MAX_BUFFER = 256 * 1024;
  const MAX_CONNECTION_BUFFER = 2 * 1024 * 1024;
  const EMPTY = new Uint8Array(0);
  const Type = Object.freeze({PING: 0x01, PONG: 0x02, RESET: 0x04, STREAM: 0x08, STREAM_FIN: 0x09, DATAGRAM: 0x30});
  const MoqType = Object.freeze({SETUP: 0x2f00, PUBLISH: 0x1d, SUBSCRIBE: 3, SUBSCRIBE_OK: 4,
    REQUEST_ERROR: 5, REQUEST_OK: 7, PUBLISH_DONE: 11, PUBLISH_NAMESPACE: 6,
    SUBSCRIBE_NAMESPACE: 0x50, SUBSCRIBE_TRACKS: 0x51, NAMESPACE: 8, NAMESPACE_DONE: 0x0e,
    FETCH: 0x16, FETCH_OK: 0x18, REQUEST_UPDATE: 2,
    BIZ_OPEN: 0x60, BIZ_OPEN_OK: 0x61, BIZ_OPEN_ERROR: 0x62, BIZ_DATA: 0x63,
    BIZ_CLOSE: 0x64, BIZ_CLOSE_OK: 0x65});
  const textEncoder = new TextEncoder();
  const textDecoder = new TextDecoder("utf-8", {fatal: true});
  class Incomplete extends Error {}
  function bytes(value) {
    if (!(value instanceof Uint8Array)) throw new TypeError("Uint8Array required");
    return value;
  }
  function concat(...parts) {
    const result = new Uint8Array(parts.reduce((sum, part) => sum + bytes(part).length, 0));
    let offset = 0;
    for (const part of parts) { result.set(part, offset); offset += part.length; }
    return result;
  }
  function encodeVarint(value, max = MAX_QUIC_VARINT) {
    if (typeof value !== "bigint" || value < 0n || value > max) throw new RangeError("invalid QUIC varint");
    const size = value < 64n ? 1 : value < 16384n ? 2 : value < (1n << 30n) ? 4 : 8;
    const result = new Uint8Array(size);
    for (let i = size - 1; i >= 0; --i) { result[i] = Number(value & 255n); value >>= 8n; }
    result[0] |= {1: 0, 2: 64, 4: 128, 8: 192}[size];
    return result;
  }
  function decodeVarint(data, offset = 0, max = MAX_QUIC_VARINT) {
    bytes(data);
    if (offset >= data.length) throw new Incomplete("truncated QUIC varint");
    const size = 1 << (data[offset] >> 6);
    if (offset + size > data.length) throw new Incomplete("truncated QUIC varint");
    let value = BigInt(data[offset] & 63);
    for (let i = 1; i < size; ++i) value = (value << 8n) | BigInt(data[offset + i]);
    if (value > max) throw new RangeError("varint exceeds allowed range");
    return {value, size}; // Longer-than-minimal encodings are valid on receive.
  }
  function encodeEnvelope(type, fields = {}) {
    if (!Object.values(Type).includes(type)) throw new RangeError("unknown envelope type");
    const keepalive = type === Type.PING || type === Type.PONG;
    const allowed = keepalive ? ["timestamp"] : type === Type.DATAGRAM ? ["payload"] : type === Type.RESET ? ["streamId", "reason"] : ["streamId", "payload"];
    if (!fields || typeof fields !== "object" || Array.isArray(fields) || Object.keys(fields).some(key => !allowed.includes(key))) {
      throw new TypeError("invalid envelope fields");
    }
    const parts = [Uint8Array.of(type)];
    if (keepalive) return concat(parts[0], encodeVarint(fields.timestamp, MAX_VARINT));
    if (type !== Type.DATAGRAM) {
      if (typeof fields.streamId !== "bigint" || fields.streamId < 0n) throw new RangeError("invalid stream ID");
      parts.push(encodeVarint(fields.streamId, MAX_VARINT));
    }
    if (type === Type.RESET) parts.push(encodeVarint(fields.reason, MAX_VARINT));
    else {
      const payload = Object.hasOwn(fields, "payload") ? bytes(fields.payload) : EMPTY;
      if ((type === Type.DATAGRAM) && !payload.length) throw new RangeError("empty payload");
      parts.push(payload);
    }
    if (parts.reduce((sum, part) => sum + part.length, 0) > MAX_MESSAGE) throw new RangeError("message too large");
    return concat(...parts);
  }
  function decodeEnvelope(data) {
    bytes(data);
    if (!data.length || data.length > MAX_MESSAGE) throw new RangeError("invalid message size");
    const type = data[0];
    if (!Object.values(Type).includes(type)) throw new RangeError("unknown envelope type");
    if (type === Type.DATAGRAM) {
      if (data.length === 1) throw new RangeError("empty datagram");
      return {type, payload: data.subarray(1)};
    }
    if (type === Type.PING || type === Type.PONG) {
      const timestamp = decodeVarint(data, 1, MAX_VARINT);
      if (1 + timestamp.size !== data.length) throw new RangeError("trailing keepalive bytes");
      return {type, timestamp: timestamp.value};
    }
    const id = decodeVarint(data, 1, MAX_VARINT);
    const offset = 1 + id.size;
    if (type === Type.RESET) {
      const reason = decodeVarint(data, offset, MAX_VARINT);
      if (offset + reason.size !== data.length) throw new RangeError("trailing RESET bytes");
      return {type, streamId: id.value, reason: reason.value};
    }
    return {type, streamId: id.value, payload: data.subarray(offset)};
  }
  function vi64(value) {
    if (typeof value !== "bigint" || value < 0n || value >= 1n << 64n) throw new RangeError("invalid vi64");
    let width = 1;
    while (width <= 8 && value >= 1n << BigInt(7 * width)) ++width;
    const data = new Uint8Array(width);
    for (let i = width - 1; i > 0; --i) { data[i] = Number(value & 255n); value >>= 8n; }
    data[0] = (255 << (9 - width)) | Number(value);
    return data;
  }
  class Reader {
    constructor(data, business = false) { this.data = bytes(data); this.offset = 0; this.business = business; }
    take(length) {
      if (typeof length === "bigint") {
        if (length > BigInt(this.data.length - this.offset)) throw new Incomplete("truncated payload");
        length = Number(length);
      }
      if (length < 0 || this.offset + length > this.data.length) throw new Incomplete("truncated payload");
      const value = this.data.subarray(this.offset, this.offset + length); this.offset += length; return value;
    }
    u8() { return this.take(1)[0]; }
    varint() {
      if (this.business) {
        const result = decodeVarint(this.data, this.offset); this.offset += result.size; return result.value;
      }
      const first = this.u8();
      let width = 1;
      for (let mask = 128; first & mask; mask >>= 1) ++width;
      let value = BigInt(first & (255 >>> width));
      for (const byte of this.take(width - 1)) value = (value << 8n) | BigInt(byte);
      return value;
    }
    string() { return textDecoder.decode(this.take(this.varint())); }
    namespace() {
      const count = this.varint();
      if (count > 32n) throw new RangeError("namespace too large");
      return Array.from({length: Number(count)}, () => this.string());
    }
    track() { return {namespace: this.namespace(), name: this.string()}; }
    pairs() {
      const result = new Map();
      let key = 0n;
      while (this.offset < this.data.length) {
        key += this.varint();
        result.set(key, key & 1n ? this.take(this.varint()).slice() : this.varint());
      }
      return result;
    }
    params() {
      const result = new Map();
      let key = 0n;
      for (let i = this.varint(); i > 0n; --i) {
        key += this.varint();
        if ([0x10n, 0x20n, 0x22n].includes(key)) result.set(key, this.u8());
        else if (key === 9n) result.set(key, {group: this.varint(), object: this.varint()});
        else if (key === 8n) result.set(key, this.varint());
        else if (key === 0x21n && this.varint() === 4n) {
          const start = {group: this.varint(), object: this.varint()};
          result.set(key, {start, end: {group: start.group + this.varint(), object: this.varint()}});
        } else throw new Error("unsupported request parameter");
      }
      return result;
    }
    finish() { if (this.offset !== this.data.length) throw new RangeError("unexpected MoQ trailing bytes"); }
  }
  function string(value) { const data = textEncoder.encode(value); return concat(encodeVarint(BigInt(data.length)), data); }
  function moqString(value) { const data = textEncoder.encode(value); return concat(vi64(BigInt(data.length)), data); }
  function namespace(parts) {
    if (!Array.isArray(parts) || !parts.length || parts.length > 32 || parts.some(part => typeof part !== "string" || !part)) {
      throw new TypeError("nonempty namespace components required");
    }
    return concat(vi64(BigInt(parts.length)), ...parts.map(moqString));
  }
  function track(value) { return concat(namespace(value.namespace), moqString(value.name)); }
  function control(type, payload) {
    bytes(payload);
    if (payload.length > 65535) throw new RangeError("control message too large");
    return concat(vi64(BigInt(type)), Uint8Array.of(payload.length >> 8, payload.length & 255), payload);
  }
  function biz(type, payload = EMPTY) { return concat(encodeVarint(BigInt(type)), encodeVarint(BigInt(payload.length)), payload); }
  function setup() { return control(MoqType.SETUP, concat(vi64(0xb0n), vi64(3n))); }
  function parseControl(type, payload) {
    const r = new Reader(payload);
    const result = {type};
    switch (type) {
      case MoqType.SETUP:
        result.params = r.pairs(); break;
      case MoqType.SUBSCRIBE:
      case MoqType.FETCH:
      case MoqType.PUBLISH:
        result.requestId = r.varint(); result.track = r.track();
        if (type === MoqType.PUBLISH) result.trackAlias = r.varint();
        result.params = r.params();
        if (type === MoqType.PUBLISH) result.properties = r.pairs();
        break;
      case MoqType.REQUEST_OK:
      case MoqType.SUBSCRIBE_OK:
      case MoqType.FETCH_OK:
        if (type === MoqType.SUBSCRIBE_OK) result.trackAlias = r.varint();
        if (type === MoqType.FETCH_OK) {
          result.endOfTrack = r.u8(); result.end = {group: r.varint(), object: r.varint()};
        }
        result.params = r.params(); result.properties = r.pairs(); break;
      case MoqType.REQUEST_ERROR:
        result.errorCode = r.varint(); result.retry = r.varint(); result.reason = r.string(); break;
      case MoqType.PUBLISH_DONE:
        result.status = r.varint(); result.streamCount = r.varint(); result.reason = r.string(); break;
      case MoqType.NAMESPACE:
      case MoqType.NAMESPACE_DONE:
        result.suffix = r.namespace(); break;
      case MoqType.REQUEST_UPDATE:
        result.requestId = r.varint(); result.params = r.params(); break;
      default: throw new RangeError("unknown MoQ message");
    }
    r.finish();
    return result;
  }
  class MessageParser {
    constructor(business = false) { this.business = business; this.buffer = EMPTY; }
    push(data, end = false) {
      if (this.buffer.length + data.length > MAX_BUFFER) throw new RangeError("MoQ receive buffer limit");
      this.buffer = concat(this.buffer, data); const messages = [];
      while (this.buffer.length) {
        const r = new Reader(this.buffer, this.business);
        let type, payload;
        try {
          type = r.varint();
          const length = this.business ? r.varint() : BigInt((r.u8() << 8) | r.u8());
          if (length > BigInt(MAX_BUFFER)) throw new RangeError("MoQ message exceeds test-client limit");
          payload = r.take(length).slice();
        } catch (error) { if (error instanceof Incomplete) break; throw error; }
        this.buffer = this.buffer.slice(r.offset);
        if (type > 0xffffn) throw new RangeError("unsupported MoQ message type");
        messages.push(this.business ? parseBiz(Number(type), payload) : parseControl(Number(type), payload));
      }
      if (end && this.buffer.length) throw new RangeError("FIN with incomplete MoQ message");
      return messages;
    }
  }
  function parseBiz(type, payload) {
    const r = new Reader(payload, true); const result = {type};
    if (type === MoqType.BIZ_OPEN) { result.version = r.varint(); result.namespace = r.string(); result.name = r.string(); }
    else if (type === MoqType.BIZ_OPEN_ERROR) { result.errorCode = r.varint(); result.reason = r.string(); }
    else if (type === MoqType.BIZ_DATA) { result.from = r.string(); result.to = r.string(); result.payload = r.take(r.data.length - r.offset).slice(); }
    else if (type === MoqType.BIZ_CLOSE) { result.errorCode = r.varint(); result.finalMessageCount = r.varint(); result.reason = r.string(); }
    else if (type === MoqType.BIZ_CLOSE_OK) result.finalMessageCount = r.varint();
    else if (type !== MoqType.BIZ_OPEN_OK) throw new RangeError("unknown BIDI message");
    r.finish(); return result;
  }
  function subgroup({trackAlias, group = 0n, subgroup = 0n, priority = 128, object = 0n, payload}) {
    bytes(payload);
    if (!payload.length) throw new RangeError("use an object status for empty objects");
    // SUBGROUP_HEADER_SG (0x14): explicit subgroup, priority, no extensions.
    return concat(vi64(0x14n), vi64(trackAlias), vi64(group), vi64(subgroup),
      Uint8Array.of(priority), vi64(object), vi64(BigInt(payload.length)), payload);
  }
  function datagram({trackAlias, group = 0n, object = 0n, priority = 128, payload}) {
    if (!bytes(payload).length) throw new RangeError("empty datagram object");
    return concat(vi64(object === 0n ? 4n : 0n), vi64(trackAlias), vi64(group),
      object === 0n ? EMPTY : vi64(object), Uint8Array.of(priority), payload);
  }
  function parseDatagram(data) {
    const r = new Reader(data); const type = Number(r.varint());
    if (type > 0x2f || (type & 0x10) || (type & 0x22) === 0x22) throw new RangeError("invalid draft-22 datagram type");
    const value = {kind: "datagram", trackAlias: r.varint(), group: r.varint(), object: (type & 4) ? 0n : r.varint(), priority: type & 8 ? 128 : r.u8()};
    if (type & 1) value.extensions = r.take(r.varint()).slice();
    if (type & 0x20) { value.status = r.varint(); r.finish(); value.payload = EMPTY; }
    else value.payload = r.take(r.data.length - r.offset).slice();
    return value;
  }
  class ObjectParser {
    constructor() { this.buffer = EMPTY; this.header = null; this.previousObject = null; }
    push(data, end = false) {
      if (this.buffer.length + data.length > MAX_BUFFER) throw new RangeError("object receive buffer limit");
      this.buffer = concat(this.buffer, data); const objects = [];
      if (!this.header) {
        const r = new Reader(this.buffer);
        try {
          const type = Number(r.varint());
          if (type === 5) this.header = {kind: "fetch", requestId: r.varint()};
          else if ((type & 0x10) && type <= 0x7d && (type & 6) !== 6) {
            const header = {kind: "subgroup", type, trackAlias: r.varint(), group: r.varint()};
            header.subgroup = (type & 4) ? r.varint() : 0n; header.priority = type & 0x20 ? 128 : r.u8(); this.header = header;
          } else throw new RangeError("unsupported draft-22 stream type");
          this.buffer = this.buffer.slice(r.offset);
        } catch (error) { if (!(error instanceof Incomplete)) throw error; }
      }
      while (this.header && this.buffer.length) {
        const r = new Reader(this.buffer); const value = {...this.header};
        try {
          if (value.kind === "fetch") {
            const flags = r.varint();
            const prev = this.previousFetch;
            if (flags > 127n || (!prev && (flags & 28n) !== 28n)) throw new RangeError("invalid FETCH flags");
            const mode = flags & 64n ? 0n : flags & 3n;
            value.group = flags & 8n ? (prev ? prev.group + 1n : 0n) + r.varint() : prev.group;
            value.subgroup = mode === 3n ? r.varint() : mode ? prev.subgroup + mode - 1n : 0n;
            value.object = flags & 4n ? (flags & 8n ? 0n : prev.object) + r.varint() : prev.object + 1n;
            value.priority = flags & 16n ? r.u8() : prev.priority;
            if (flags & 32n) value.extensions = r.take(r.varint()).slice();
          } else {
            const delta = r.varint(); value.object = this.previousObject === null ? delta : this.previousObject + delta + 1n;
            if (value.type & 1) value.extensions = r.take(r.varint()).slice();
            if ((value.type & 6) === 2 && this.previousObject === null) value.subgroup = value.object;
          }
          const length = r.varint();
          if (length > BigInt(MAX_BUFFER)) throw new RangeError("object exceeds test-client limit");
          value.status = length || value.kind === "fetch" ? 0n : r.varint(); value.payload = r.take(length).slice();
          if (value.kind === "fetch") this.previousFetch = value;
          if (value.kind === "subgroup" && (value.type & 6) === 2 && this.previousObject === null) this.header.subgroup = value.object;
          this.previousObject = value.object; this.buffer = this.buffer.slice(r.offset); objects.push(value);
        } catch (error) { if (error instanceof Incomplete) break; throw error; }
      }
      if (end && (!this.header || this.buffer.length)) throw new RangeError("FIN with incomplete MoQ object");
      return objects;
    }
  }
  class Events {
    constructor() { this.listeners = new Set(); }
    on(listener) { this.listeners.add(listener); return () => this.listeners.delete(listener); }
    emit(event) { for (const listener of [...this.listeners]) listener(event); }
    waitFor(predicate, timeout = 5000) {
      return new Promise((resolve, reject) => {
        const cleanup = () => { clearTimeout(timer); off(); };
        const off = this.on(event => {
          if (predicate(event)) { cleanup(); resolve(event); }
          else if (event.kind === "closed") { cleanup(); reject(new Error("connection closed before expected event")); }
        });
        const timer = setTimeout(() => { cleanup(); reject(new Error("expected event timed out")); }, timeout);
      });
    }
  }
  class WebSocketTransport extends Events {
    constructor(socket) {
      super(); this.socket = socket; this.streams = new Map(); this.nextLocal = [0n, 2n]; this.nextRemote = [1n, 3n]; this.pingTimer = null;
      this.writeChain = Promise.resolve(); this.pendingBytes = 0; this.pendingOperations = 0; this.closed = false;
      this.pendingPing = null;
    }
    async writable() {
      const deadline = Date.now() + 5000;
      while (!this.closed && this.socket.readyState === 1 && this.socket.bufferedAmount > 256 * 1024) {
        if (Date.now() >= deadline) throw new Error("WebSocket send backpressure timeout");
        await new Promise(resolve => setTimeout(resolve, 8));
      }
      if (this.closed || this.socket.readyState !== 1) throw new Error("WebSocket is not open");
    }
    enqueue(size, operation) {
      if (size > MAX_BUFFER || this.pendingBytes + size > MAX_CONNECTION_BUFFER || this.pendingOperations >= 256) {
        return Promise.reject(new RangeError("send queue limit"));
      }
      this.pendingBytes += size; ++this.pendingOperations;
      const result = this.writeChain.then(operation).finally(() => { this.pendingBytes -= size; --this.pendingOperations; });
      this.writeChain = result.catch(() => {});
      return result;
    }
    async writeEnvelope(type, fields) {
      await this.writable();
      if ((type === Type.STREAM || type === Type.STREAM_FIN) && !this.streams.has(fields.streamId)) throw new Error("stream cancelled before send");
      this.socket.send(encodeEnvelope(type, fields));
    }
    openStream(uni = false, payload = EMPTY, signal) {
      const copy = bytes(payload).slice();
      return this.enqueue(copy.length, async () => {
        await this.writable();
        if (signal && signal.aborted) throw new Error("pending stream cancelled");
        if (this.streams.size >= 256) throw new RangeError("active stream limit");
        const streamId = this.nextLocal[uni ? 1 : 0];
        if (streamId > MAX_VARINT) throw new RangeError("stream ID exhausted");
        const stream = {id: streamId, local: true, uni, sentFin: false, receivedFin: false, pendingBytes: 0};
        const limit = STREAM_CHUNK - 1 - encodeVarint(streamId).length;
        this.nextLocal[uni ? 1 : 0] += 4n; this.streams.set(streamId, stream);
        this.socket.send(encodeEnvelope(Type.STREAM, {streamId, payload: copy.subarray(0, limit)}));
        for (let offset = limit; offset < copy.length; offset += limit) {
          await this.writeEnvelope(Type.STREAM, {streamId, payload: copy.subarray(offset, offset + limit)});
        }
        return stream;
      });
    }
    sendStream(streamId, payload = EMPTY, end = false) {
      const copy = bytes(payload).slice();
      const owner = this.streams.get(streamId);
      if (!owner || owner.pendingBytes + copy.length > MAX_BUFFER) return Promise.reject(new RangeError("stream send queue limit"));
      owner.pendingBytes += copy.length;
      return this.enqueue(copy.length, async () => {
        const stream = this.streams.get(streamId);
        if (!stream || stream.sentFin || (stream.uni && !stream.local)) throw new Error("stream cannot send");
        if (!copy.length && !end) { await this.writeEnvelope(Type.STREAM, {streamId}); return; }
        const limit = STREAM_CHUNK - 1 - encodeVarint(streamId).length;
        for (let offset = 0; offset < copy.length || (end && offset === 0); offset += limit) {
          const final = end && offset + limit >= copy.length;
          await this.writeEnvelope(final ? Type.STREAM_FIN : Type.STREAM, {streamId, payload: copy.subarray(offset, offset + limit)});
        }
        if (end) { stream.sentFin = true; this.collect(stream); }
      }).finally(() => { owner.pendingBytes -= copy.length; });
    }
    resetStream(streamId, reason = 0n) {
      encodeVarint(reason, MAX_VARINT);
      if (!this.streams.has(streamId)) return Promise.reject(new Error("stream is not active"));
      this.streams.delete(streamId); this.emit({kind: "reset", streamId, reason, local: true});
      return this.enqueue(0, () => this.writeEnvelope(Type.RESET, {streamId, reason}));
    }
    sendDatagram(payload) { const copy = bytes(payload).slice(); return this.enqueue(copy.length, () => this.writeEnvelope(Type.DATAGRAM, {payload: copy})); }
    collect(stream) { if (stream.uni ? (stream.local ? stream.sentFin : stream.receivedFin) : stream.sentFin && stream.receivedFin) this.streams.delete(stream.id); }
    receive(data) {
      const message = decodeEnvelope(data); // Validate full message before state changes.
      if (message.type === Type.DATAGRAM) { this.emit({kind: "datagram", payload: message.payload}); return; }
      if (message.type === Type.PONG) {
        if (this.pendingPing && message.timestamp === this.pendingPing.timestamp) {
          const rttMs = performance.now() - this.pendingPing.sentAt;
          this.pendingPing = null;
          this.emit({kind: "rtt", timestamp: message.timestamp, rttMs});
        }
        return;
      }
      if (message.type === Type.PING) { this.enqueue(0, () => this.writeEnvelope(Type.PONG, {timestamp: message.timestamp})).catch(() => this.close(4003)); return; }
      const id = message.streamId;
      let stream = this.streams.get(id);
      if (!stream) {
        const uni = (id & 2n) !== 0n, index = uni ? 1 : 0;
        if (message.type === Type.RESET || (id & 1n) !== 1n || id < this.nextRemote[index]) throw new RangeError("inactive or invalid peer stream ID");
        this.nextRemote[index] = id + 4n;
        if (this.streams.size >= 256) { this.enqueue(0, () => this.writeEnvelope(Type.RESET, {streamId: id, reason: 1n})).catch(() => this.close(4003)); return; }
        stream = {id, local: false, uni, sentFin: false, receivedFin: false, pendingBytes: 0};
        this.streams.set(id, stream); this.emit({kind: "stream", stream});
        if (!this.streams.has(id)) return;
      }
      if (message.type === Type.RESET) {
        this.streams.delete(id); this.emit({kind: "reset", streamId: id, reason: message.reason, local: false}); return;
      }
      if ((stream.uni && stream.local) || stream.receivedFin) throw new RangeError("invalid stream receive direction/state");
      const end = message.type === Type.STREAM_FIN;
      if (end) stream.receivedFin = true;
      if (message.payload.length || end) this.emit({kind: "data", stream, payload: message.payload, end});
      if (end) this.collect(stream);
    }
    sendPing() {
      return this.enqueue(0, async () => {
        await this.writable();
        const timestamp = BigInt(Math.floor(performance.now() * 1000));
        const encoded = encodeEnvelope(Type.PING, {timestamp});
        // Keep only the latest sample: missing/late PONGs cannot grow state.
        this.pendingPing = {timestamp, sentAt: performance.now()};
        try { this.socket.send(encoded); }
        catch (error) { this.pendingPing = null; throw error; }
      });
    }
    startKeepalive(interval = 10000) {
      if (this.pingTimer) return;
      this.pingTimer = setInterval(() => {
        if (!this.closed) this.sendPing().catch(() => this.close(4003));
      }, interval);
      if (this.pingTimer.unref) this.pingTimer.unref();
    }
    stopKeepalive() { clearInterval(this.pingTimer); this.pingTimer = null; this.pendingPing = null; }
    close(code = 1000) { this.stopKeepalive(); if (!this.closed) this.socket.close(code); }
    didClose(code) { this.stopKeepalive(); this.closed = true; this.streams.clear(); this.emit({kind: "closed", code}); }
  }
  class Client extends Events {
    constructor() {
      super(); this.state = "NEW"; this.nextRequestId = 0n; this.pending = new Map(); this.parsers = new Map();
      this.remoteControl = null; this.controlStreamId = null; this.incomingSetupBytes = 0;
    }
    async connect(url, {WebSocketClass = globalThis.WebSocket, timeout = 5000} = {}) {
      if (this.state !== "NEW") throw new Error("create a new client for every connection");
      const initial = setup();
      if (initial.length + 2 * Math.ceil(initial.length / 16382) > 65536) throw new RangeError("SETUP send limit");
      this.state = "CONNECTING";
      const socket = new WebSocketClass(url, SUBPROTOCOL); this.socket = socket; socket.binaryType = "arraybuffer";
      this.transport = new WebSocketTransport(socket); this.transport.on(event => this.handleTransport(event));
      return new Promise((resolve, reject) => {
        let done = false;
        const finish = error => { if (done) return; done = true; clearTimeout(timer); off(); error ? reject(error) : resolve(this); };
        const off = this.on(event => { if (event.kind === "ready") finish(); else if (event.kind === "closed" || event.kind === "error") finish(new Error("MoQ SETUP failed")); });
        const timer = setTimeout(() => { finish(new Error("MoQ SETUP timeout")); socket.close(4005); }, timeout);
        socket.onopen = async () => {
          if (socket.protocol !== SUBPROTOCOL) { finish(new Error("WebSocket subprotocol mismatch")); socket.close(4001); return; }
          this.state = "WAIT_SETUP"; this.controlStreamId = 2n; this.transport.startKeepalive();
          try { await this.transport.openStream(true, initial); }
          catch (error) { finish(error); socket.close(4003); }
        };
        socket.onmessage = event => {
          try {
            if (!(event.data instanceof ArrayBuffer)) throw new TypeError("binary WebSocket message required");
            if (this.state === "WAIT_SETUP") { this.incomingSetupBytes += event.data.byteLength; if (this.incomingSetupBytes > 65536) throw new RangeError("SETUP receive limit"); }
            this.transport.receive(new Uint8Array(event.data));
          } catch (error) { this.emit({kind: "error", message: error.message}); socket.close(event.data.byteLength > MAX_MESSAGE ? 4002 : 4001); }
        };
        socket.onerror = () => finish(new Error("WebSocket connection failed"));
        socket.onclose = event => { this.state = "CLOSED"; this.transport.didClose(event.code); finish(new Error("WebSocket closed during SETUP")); };
      });
    }
    ready() { if (this.state !== "READY") throw new Error("MoQ is not READY"); }
    handleTransport(event) {
      if (event.kind === "rtt") { this.emit(event); return; }
      if (event.kind === "closed") {
        this.parsers.clear();
        for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(new Error("connection closed")); }
        this.pending.clear(); this.emit(event); return;
      }
      if (event.kind === "reset") {
        this.finishStream(event.streamId);
        this.emit(event); return;
      }
      const stream = event.stream;
      if (this.state !== "READY") {
        if (event.kind === "stream" && stream.uni && this.remoteControl === null) this.remoteControl = stream.id;
        if (!stream || stream.id !== this.remoteControl) throw new Error("business before SETUP");
      }
      if (event.kind === "datagram") { this.emit(parseDatagram(event.payload)); return; }
      if (event.kind === "stream") {
        this.parsers.set(stream.id, stream.uni && stream.id !== this.remoteControl ? new ObjectParser() : new MessageParser());
        this.emit(event); return;
      }
      if (event.kind !== "data") return;
      const parser = this.parsers.get(stream.id);
      if (!parser) throw new Error("missing stream parser");
      const buffered = [...this.parsers.values()].reduce((sum, value) => sum + value.buffer.length, 0);
      if (buffered + event.payload.length > MAX_CONNECTION_BUFFER) throw new RangeError("connection receive limit");
      for (const value of parser.push(event.payload, event.end)) {
        if (parser instanceof ObjectParser) this.emit({...value, objectKind: value.kind, kind: "object", streamId: stream.id});
        else if (parser.business) this.emit({...value, kind: "biz", streamId: stream.id});
        else this.handleControl(value, stream);
      }
      if (event.end) { this.finishStream(stream.id); this.emit({kind: "fin", streamId: stream.id}); }
    }
    finishStream(id) {
      this.parsers.delete(id);
      if (id === this.remoteControl || id === this.controlStreamId) this.close(4001);
      const pending = this.pending.get(id);
      if (pending) {
        this.pending.delete(id); clearTimeout(pending.timer); pending.reject(new Error("request stream closed"));
      }
    }
    handleControl(message, stream) {
      if (this.state === "WAIT_SETUP") {
        if (message.type !== MoqType.SETUP || stream.id !== this.remoteControl) throw new Error("invalid SETUP");
        this.state = "READY"; this.bidiVersion = message.params.get(0xb0n); this.emit({kind: "ready", version: VERSION}); return;
      }
      if (message.type === MoqType.SETUP) throw new Error("repeated SETUP");
      message.streamId = stream.id;
      message.requestId ??= stream.requestId;
      const pending = this.pending.get(stream.id);
      if (pending && (pending.ok === message.type || message.type === MoqType.REQUEST_ERROR)) {
        this.pending.delete(stream.id); clearTimeout(pending.timer);
        if (message.errorCode !== undefined) pending.reject(new Error("MoQ request rejected: " + message.errorCode));
        else pending.resolve(message);
      }
      this.emit({kind: "control", ...message});
    }
    async request(type, payload, ok = MoqType.REQUEST_OK, timeout = 5000) {
      this.ready();
      if (this.pending.size >= 128) throw new RangeError("pending request limit");
      const requestId = this.nextRequestId; this.nextRequestId += 2n;
      const stream = await this.transport.openStream(false, control(type, concat(vi64(requestId), payload)));
      stream.requestId = requestId;
      this.parsers.set(stream.id, new MessageParser());
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          this.pending.delete(stream.id); this.parsers.delete(stream.id);
          this.transport.resetStream(stream.id).catch(() => {});
          reject(new Error("MoQ request timed out"));
        }, timeout);
        this.pending.set(stream.id, {resolve, reject, timer, ok});
      });
    }
    publish(fullTrackName, trackAlias = 1n) {
      return this.request(MoqType.PUBLISH, concat(track(fullTrackName), vi64(trackAlias), Uint8Array.of(0)));
    }
    subscribe(fullTrackName) {
      return this.request(MoqType.SUBSCRIBE, concat(track(fullTrackName), Uint8Array.of(0)), MoqType.SUBSCRIBE_OK);
    }
    publishNamespace(parts) { return this.request(MoqType.PUBLISH_NAMESPACE, concat(namespace(parts), Uint8Array.of(0))); }
    subscribeNamespace(parts) { return this.request(MoqType.SUBSCRIBE_NAMESPACE, concat(namespace(parts), Uint8Array.of(0))); }
    subscribeTracks(parts) { return this.request(MoqType.SUBSCRIBE_TRACKS, concat(namespace(parts), Uint8Array.of(0))); }
    fetch(fullTrackName, start, end) {
      return this.request(MoqType.FETCH, concat(track(fullTrackName), Uint8Array.of(1, 0x21, 4),
        vi64(start.group), vi64(start.object), vi64(end.group - start.group), vi64(end.object)), MoqType.FETCH_OK);
    }
    acknowledgePublish(message, accept = true) {
      if (!accept) return this.transport.sendStream(message.streamId, control(MoqType.REQUEST_ERROR, Uint8Array.of(3, 0, 0)), true);
      return this.transport.sendStream(message.streamId, control(MoqType.REQUEST_OK, Uint8Array.of(0)));
    }
    acknowledgeSubscribe(message, trackAlias) {
      return this.transport.sendStream(message.streamId, control(MoqType.SUBSCRIBE_OK, concat(vi64(trackAlias), Uint8Array.of(0))));
    }
    async sendObject(value) {
      this.ready(); const stream = await this.transport.openStream(true, subgroup(value));
      await this.transport.sendStream(stream.id, EMPTY, true); return stream.id;
    }
    sendObjectDatagram(value) { this.ready(); return this.transport.sendDatagram(datagram(value)); }
    async sendFetchResponse(request, end, objects) {
      const reply = concat(Uint8Array.of(0), vi64(end.group), vi64(end.object), Uint8Array.of(0));
      await this.transport.sendStream(request.streamId, control(MoqType.FETCH_OK, reply), true);
      const stream = await this.transport.openStream(true, concat(vi64(5n), vi64(request.requestId)));
      let previous;
      for (const object of objects) {
        const payload = bytes(object.payload);
        const sameGroup = previous && object.group === previous.group;
        const encoded = concat(Uint8Array.of(sameGroup ? 0x17 : 0x1f),
          sameGroup ? EMPTY : vi64(previous ? object.group - previous.group - 1n : object.group),
          vi64(object.subgroup || 0n), vi64(sameGroup ? object.object - previous.object : object.object),
          Uint8Array.of(object.priority ?? 128), vi64(BigInt(payload.length)), payload);
        await this.transport.sendStream(stream.id, encoded);
        previous = object;
      }
      await this.transport.sendStream(stream.id, EMPTY, true); return stream.id;
    }
    async openBidi(fullTrackName) {
      this.ready();
      if (this.bidiVersion !== 3n) throw new Error("BIDI v3 was not negotiated");
      const ns = fullTrackName.namespace.join("/");
      if (textEncoder.encode(ns).length > 127 || textEncoder.encode(fullTrackName.name).length > 31) throw new RangeError("BIDI identity limit");
      const stream = await this.transport.openStream(false, biz(MoqType.BIZ_OPEN, concat(encodeVarint(3n), string(ns), string(fullTrackName.name))));
      this.parsers.set(stream.id, new MessageParser(true)); return stream.id;
    }
    sendBidi(streamId, from, to, payload) {
      this.ready();
      if (!bytes(payload).length || textEncoder.encode(from).length > 128 || textEncoder.encode(to).length > 128) throw new RangeError("invalid BIDI data");
      return this.transport.sendStream(streamId, biz(MoqType.BIZ_DATA, concat(string(from), string(to), payload)));
    }
    acknowledgeBidi(streamId) { this.ready(); return this.transport.sendStream(streamId, biz(MoqType.BIZ_OPEN_OK)); }
    closeBidi(streamId, finalMessageCount, reason = "") {
      return this.transport.sendStream(streamId, biz(MoqType.BIZ_CLOSE, concat(encodeVarint(0n), encodeVarint(finalMessageCount), string(reason))));
    }
    acknowledgeBidiClose(streamId, finalMessageCount) {
      return this.transport.sendStream(streamId, biz(MoqType.BIZ_CLOSE_OK, encodeVarint(finalMessageCount)), true);
    }
    close(code = 1000) { if (this.transport) this.transport.close(code); }
  }
  return {Client, WebSocketTransport, Type, MoqType, SUBPROTOCOL, VERSION, MAX_VARINT, MAX_MESSAGE,
    encodeVarint, decodeVarint, encodeEnvelope, decodeEnvelope, concat, control, biz, setup,
    vi64, namespace, track, subgroup, datagram, parseDatagram, parseControl, MessageParser, ObjectParser};
});
