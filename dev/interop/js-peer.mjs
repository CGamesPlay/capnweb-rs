// Serves a capnweb test object over HTTP batch and WebSocket at /api on an
// ephemeral port, then prints "LISTENING <port>" on stdout.
import http from "node:http";
import { pathToFileURL } from "node:url";
import { WebSocketServer } from "ws";
import { RpcTarget, newWebSocketRpcSession, nodeHttpBatchRpcResponse } from "capnweb";

// The interop test API. src/lib.rs serves the same API from Rust.
// Each session gets its own instance, so liveCounters() counts only the
// counters of the session that asks.
export class TestTarget extends RpcTarget {
  #live = { count: 0 };

  square(n) {
    return n * n;
  }

  range(n) {
    return Array.from({ length: n }, (_, i) => i);
  }

  makeCounter(start) {
    return new Counter(start, this.#live);
  }

  addTo(counter, n) {
    return counter.plus(n);
  }

  liveCounters() {
    return this.#live.count;
  }

  // Parameters are disposed when the call returns, so the result is a dup.
  mirror(cap) {
    return cap.dup();
  }

  wrap(cap) {
    return new Forwarder(cap);
  }

  callBack(callback, n) {
    return callback.square(n);
  }

  fail(message) {
    throw new RangeError(message);
  }

  numbers(n) {
    return ReadableStream.from(this.range(n));
  }

  // Returning the received stream itself yields an empty stream to a JS
  // client (capnweb 0.13.1), so the bytes go through a new stream.
  echoBytes(stream) {
    return stream.pipeThrough(new TransformStream());
  }

  async sum(stream) {
    let total = 0;
    for await (const n of stream) total += n;
    return total;
  }

  async blobText(blob) {
    return [blob.type, await blob.text()];
  }

  async requestSummary(request) {
    return [request.method, request.url, [...request.headers], await request.text()];
  }

  makeResponse(text) {
    return new Response(text, { status: 201, statusText: "Created", headers: { "x-test": "1" } });
  }
}

// Forwards square() to a received capability.
class Forwarder extends RpcTarget {
  #cap;

  constructor(cap) {
    super();
    this.#cap = cap.dup();
  }

  square(n) {
    return this.#cap.square(n);
  }

  [Symbol.dispose]() {
    this.#cap[Symbol.dispose]();
  }
}

// Adds to its starting value. Counted in `live` until released.
class Counter extends RpcTarget {
  #start;
  #live;

  constructor(start, live) {
    super();
    this.#start = start;
    this.#live = live;
    live.count++;
  }

  plus(n) {
    return this.#start + n;
  }

  [Symbol.dispose]() {
    this.#live.count--;
  }
}

// Serves `makeTarget(session)` over HTTP batch and WebSocket at /api on an
// ephemeral port of `host`, a new one per session. For a WebSocket session,
// `session()` returns the stub for the client's main object. Resolves to the
// listening server.
export function serve(makeTarget, host = "127.0.0.1") {
  const server = http.createServer(async (request, response) => {
    if (request.headers.upgrade?.toLowerCase() === "websocket") return;
    if (request.url === "/api") {
      try {
        await nodeHttpBatchRpcResponse(request, response, makeTarget());
      } catch (err) {
        response.writeHead(500, { "content-type": "text/plain" });
        response.end(String(err?.stack || err));
      }
      return;
    }
    response.writeHead(404);
    response.end();
  });
  new WebSocketServer({ server, path: "/api" }).on("connection", (ws) => {
    let session;
    session = newWebSocketRpcSession(ws, makeTarget(() => session));
  });
  return new Promise((resolve) => server.listen(0, host, () => resolve(server)));
}

export const startPeer = () => serve(() => new TestTarget());

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const server = await startPeer();
  console.log(`LISTENING ${server.address().port}`);
}
