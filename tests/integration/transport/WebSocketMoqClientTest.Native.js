"use strict";
// Test-only adapter: the native process owns real QUIC. The framing here is
// local IPC, not a WebSocket connection or a new network protocol.
const {spawn} = require("node:child_process");
const fs = require("node:fs");
const {SUBPROTOCOL, MAX_MESSAGE} = require("./WebSocketMoqClient.js");

function nativeWebSocketClass(command, stderrPath) {
  if (!Array.isArray(command) || !command.length || command.some(value => typeof value !== "string")) {
    throw new TypeError("nativeCommand must be a nonempty argv array");
  }
  return class NativeSocket {
    constructor(_url, protocol) {
      if (protocol !== SUBPROTOCOL) throw new Error("unexpected test IPC protocol");
      this.protocol = protocol; this.readyState = 0; this.binaryType = "arraybuffer";
      this.incoming = Buffer.alloc(0); this.reportedClose = false; this.closeCode = 1006;
      this.stderr = stderrPath ? fs.createWriteStream(stderrPath, {flags: "a", mode: 0o600}) : null;
      this.child = spawn(command[0], command.slice(1), {stdio: ["pipe", "pipe", "pipe"]});
      this.child.stderr.on("data", data => { if (this.stderr) this.stderr.write(data); });
      this.child.stdout.on("data", data => {
        try {
          this.incoming = Buffer.concat([this.incoming, data]);
          let offset = 0;
          while (this.incoming.length - offset >= 4) {
            const length = this.incoming.readUInt32BE(offset);
            if (length > MAX_MESSAGE) throw new Error("native IPC envelope exceeds configured test limit");
            if (this.incoming.length - offset < 4 + length) break;
            offset += 4;
            if (length === 0) {
              if (this.readyState !== 0) throw new Error("duplicate native QUIC handshake notification");
              this.readyState = 1; if (this.onopen) this.onopen({type: "open"});
            } else {
              if (this.readyState !== 1) throw new Error("native data before QUIC handshake");
              const payload = Uint8Array.from(this.incoming.subarray(offset, offset + length));
              if (this.onmessage) this.onmessage({data: payload.buffer});
            }
            offset += length;
          }
          this.incoming = this.incoming.subarray(offset);
          if (this.incoming.length > MAX_MESSAGE + 4) throw new Error("native IPC receive buffer limit");
        } catch (error) {
          if (this.onerror) this.onerror({message: error.message}); this.close(4001);
        }
      });
      this.child.stdin.on("error", () => { if (this.onerror && this.readyState < 2) this.onerror({message: "native input closed"}); });
      this.child.on("error", () => { if (this.onerror) this.onerror({message: "cannot start native QUIC helper"}); this.didClose(1006); });
      this.child.on("close", (code, signal) => {
        if (this.stderr) this.stderr.write(JSON.stringify({helperExitCode: code, helperSignal: signal}) + "\n");
        this.didClose(code === 0 && this.readyState === 2 ? this.closeCode : 1006);
      });
    }
    get bufferedAmount() { return this.child.stdin.writableLength; }
    send(data) {
      if (this.readyState !== 1) throw new Error("native QUIC connection is not open");
      if (!(data instanceof Uint8Array) || !data.length || data.length > MAX_MESSAGE) throw new RangeError("invalid native IPC envelope");
      const length = Buffer.alloc(4); length.writeUInt32BE(data.length);
      this.child.stdin.write(Buffer.concat([length, Buffer.from(data)]));
    }
    close(code = 1000) {
      if (this.readyState >= 2) return;
      this.closeCode = code; this.readyState = 2; this.child.stdin.end();
      this.closeTimer = setTimeout(() => this.child.kill("SIGTERM"), 1500);
      this.closeTimer.unref();
    }
    didClose(code) {
      if (this.reportedClose) return;
      this.reportedClose = true; this.readyState = 3;
      clearTimeout(this.closeTimer); this.incoming = Buffer.alloc(0);
      if (this.stderr) this.stderr.end();
      if (this.onclose) this.onclose({code, reason: ""});
    }
  };
}
module.exports = {nativeWebSocketClass};
