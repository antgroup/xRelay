// SPDX-License-Identifier: MIT
"use strict";

const path = require("node:path");
const {setTimeout: delay} = require("node:timers/promises");
const {Client, MoqType} = require("../tests/integration/transport/WebSocketMoqClient.js");
const {nativeWebSocketClass} = require("../tests/integration/transport/WebSocketMoqClientTest.Native.js");

const alias = 1n;

async function main() {
  const [transport, ...args] = process.argv.slice(2);
  const quic = transport === "quic";
  const role = quic && ["alice", "bob"].includes(args[0]) ? args.shift() : transport;
  const [endpoint] = args;
  if ((!quic && transport !== "ws") || args.length > 1 || (endpoint && !endpoint.includes("://"))) {
    throw new Error("Usage: node examples/data-track.js quic [alice|bob] [quic://host:port] | ws [ws(s)://host:port/path]");
  }

  const peer = {alice: "bob", bob: "alice", quic: "ws", ws: "quic"}[role];
  const track = {namespace: ["demo", role], name: "data"};
  const peerNamespace = ["demo", peer];
  const message = role === transport ? `this is ${role} client` : `Hello from ${role}`;
  const url = new URL(endpoint || (quic ? "quic://127.0.0.1:8800" : "wss://127.0.0.1:8801/ws"));
  const options = {};
  if (quic) {
    if (url.protocol !== "quic:" || !url.port) throw new Error("The QUIC client needs a quic://host:port endpoint");
    const binary = path.resolve(__dirname, "../build/src/transport/native_moq_client");
    options.WebSocketClass = nativeWebSocketClass([binary, url.hostname, url.port, url.hostname]);
  } else if (!["ws:", "wss:"].includes(url.protocol)) {
    throw new Error("The WS client needs a ws:// or wss:// endpoint");
  } else if (typeof globalThis.WebSocket !== "function") {
    try {
      options.WebSocketClass = require("undici").WebSocket;
    } catch (error) {
      if (error.code !== "MODULE_NOT_FOUND") throw error;
    }
    if (typeof options.WebSocketClass !== "function") {
      throw new Error("The demo needs built-in WebSocket support or undici.WebSocket. On Ubuntu 24.04, install node-undici.");
    }
  }

  const client = new Client();
  let stopping = false;
  function stop() {
    stopping = true;
    client.close();
  }
  function fail(error) {
    console.error(error.message);
    process.exitCode = 1;
    stop();
  }
  client.on(event => {
    if (event.kind === "control" && event.type === MoqType.PUBLISH) {
      const wanted = event.track.name === "data" && event.track.namespace.length === 2 &&
        event.track.namespace.every((part, index) => part === peerNamespace[index]);
      client.acknowledgePublish(event, wanted).catch(fail);
    } else if (event.kind === "control" && event.type === MoqType.SUBSCRIBE) {
      client.acknowledgeSubscribe(event, alias).catch(fail);
    } else if (event.kind === "object" && event.objectKind === "subgroup") {
      const text = Buffer.from(event.payload).toString("utf8");
      console.log(`received group=${event.group} object=${event.object} ${JSON.stringify(text)}`);
    } else if (event.kind === "error") {
      fail(new Error(event.message));
    } else if (event.kind === "closed" && !stopping) {
      console.error(`Relay connection closed (code ${event.code})`);
      process.exitCode = 1;
    }
  });
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);
  try {
    await client.connect(url.href, options);
    await client.subscribeTracks(peerNamespace);
    await client.publish(track, alias);
    console.log(`Publishing demo/${role}/data and following ${peerNamespace.join("/")}/data`);
    for (let group = 1n; !stopping && client.state === "READY"; group++) {
      const text = `${new Date().toISOString()} ${message}`;
      await client.sendObject({trackAlias: alias, group, payload: Buffer.from(text)});
      console.log(`sent group=${group} object=0 ${JSON.stringify(text)}`);
      await delay(1000);
    }
  } catch (error) {
    stop();
    throw error;
  }
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
