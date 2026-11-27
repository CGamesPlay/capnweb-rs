// The JS client against a peer serving the test API, over HTTP batch and
// WebSocket. The peer is at RPC_URL (an http:// URL for its /api endpoint);
// without it, the JS peer is started here. tests/js_client.rs runs
// this file against the Rust peer. Scenarios that need the server to call the
// client run over WebSocket only, because a batch cannot answer the server.
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { RpcTarget, newHttpBatchRpcSession, newWebSocketRpcSession } from "capnweb";
import { startPeer } from "./js-peer.mjs";

let url = process.env.RPC_URL;
if (!url) {
  let server;
  before(async () => {
    server = await startPeer();
    url = `http://127.0.0.1:${server.address().port}/api`;
  });
  after(() => server.close());
}

const transports = {
  batch: () => newHttpBatchRpcSession(url),
  websocket: () => newWebSocketRpcSession(url.replace(/^http/, "ws")),
};

class Squarer extends RpcTarget {
  square(n) {
    if (n < 0) throw new RangeError("not today");
    return n * n;
  }
}

const scenarios = {
  async calls(api) {
    assert.equal(await api.square(3), 9);
  },

  async pipelining(api) {
    assert.equal(await api.makeCounter(5).plus(2), 7);
  },

  async map(api) {
    const sums = api.range(3).map((i) => api.makeCounter(i).plus(10));
    assert.deepEqual(await sums, [10, 11, 12]);
  },

  async errors(api) {
    // RpcPromise is a callable proxy, which assert.rejects would call.
    await assert.rejects(async () => await api.fail("bad input"), { name: "RangeError", message: "bad input" });
  },

  async callbacks(api) {
    assert.equal(await api.callBack(new Squarer(), 4), 16);
    await assert.rejects(async () => await api.callBack(new Squarer(), -1), {
      name: "RangeError",
      message: "not today",
    });
  },

  async capabilitiesSentBack(api) {
    using counter = await api.makeCounter(5);
    assert.equal(await api.addTo(counter, 2), 7);
  },

  async mirroredCapabilities(api) {
    for (const method of ["mirror", "wrap"]) {
      let released = false;
      class Watched extends Squarer {
        [Symbol.dispose]() {
          released = true;
        }
      }
      {
        using mirrored = await api[method](new Watched());
        assert.equal(await mirrored.square(3), 9);
        // Pipelined promises are not disposed by awaiting them.
        using nested = api[method](mirrored);
        assert.equal(await nested.square(4), 16);
      }
      // The release message is sent asynchronously.
      for (let i = 0; i < 100 && !released; i++) {
        await api.square(1);
        await sleep(10);
      }
      assert.ok(released, `the ${method} capability was not released`);
    }
  },

  async streamsFromTheServer(api) {
    const numbers = [];
    for await (const n of await api.numbers(3)) numbers.push(n);
    assert.deepEqual(numbers, [0, 1, 2]);
  },

  async streamsToTheServer(api) {
    assert.equal(await api.sum(ReadableStream.from([1, 2, 3])), 6);
  },

  async byteStreams(api) {
    const chunks = Array.from({ length: 1000 }, (_, i) =>
      Uint8Array.from({ length: 37 }, (_, j) => (i * 37 + j) % 251));
    const echoed = [];
    for await (const chunk of await api.echoBytes(ReadableStream.from(chunks))) {
      assert.ok(chunk instanceof Uint8Array);
      echoed.push(chunk);
    }
    assert.deepEqual(Buffer.concat(echoed), Buffer.concat(chunks));
  },

  async blobs(api) {
    const blob = new Blob(["hello ", "blob"], { type: "text/plain" });
    assert.deepEqual(await api.blobText(blob), ["text/plain", "hello blob"]);
  },

  async requests(api) {
    const request = new Request("https://example.com/x", {
      method: "POST",
      headers: { "x-a": "1" },
      body: "payload",
    });
    assert.deepEqual(await api.requestSummary(request), [
      "POST",
      "https://example.com/x",
      [["content-type", "text/plain;charset=UTF-8"], ["x-a", "1"]],
      "payload",
    ]);
  },

  async responses(api) {
    const response = await api.makeResponse("hello");
    assert.equal(response.status, 201);
    assert.equal(response.statusText, "Created");
    assert.equal(response.headers.get("x-test"), "1");
    assert.equal(await response.text(), "hello");
  },

  async disposal(api) {
    const counter = await api.makeCounter(1);
    assert.equal(await api.liveCounters(), 1);
    counter[Symbol.dispose]();
    // The release message is sent asynchronously.
    for (let i = 0; i < 100; i++) {
      if ((await api.liveCounters()) === 0) return;
      await sleep(10);
    }
    assert.fail("the counter was not released");
  },
};

const batchScenarios = ["calls", "pipelining", "map", "errors"];

for (const [transport, connect] of Object.entries(transports)) {
  for (const [name, scenario] of Object.entries(scenarios)) {
    if (transport === "batch" && !batchScenarios.includes(name)) continue;
    test(`${transport}: ${name}`, async () => {
      using api = connect();
      await scenario(api);
    });
  }
}
