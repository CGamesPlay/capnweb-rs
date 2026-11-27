// The JS benchmark peer, implementing the same interface as the Rust peer in
// src/main.rs. `serve <host>` listens on `host` and prints `LISTENING <port>`;
// `client <url> <workload> <warmup-secs> <measure-secs>` runs a workload
// against a server and prints one JSON result line.

import { setTimeout as sleep } from "node:timers/promises";
import { RpcTarget, newWebSocketRpcSession } from "capnweb";
import { serve } from "../interop/js-peer.mjs";

// How long to wait for the receiver's counts to settle after sending.
const SETTLE_TIMEOUT_MS = 30000;
// Calls kept in flight by the caps-call workload.
const CALLS_IN_FLIGHT = 64;

// A capability holding a number. Counted in `live` until disposed.
class Item extends RpcTarget {
  #n;
  #live;

  constructor(n, live) {
    super();
    this.#n = n;
    this.#live = live;
    live.count++;
  }

  get() {
    return this.#n;
  }

  [Symbol.dispose]() {
    this.#live.count--;
  }
}

// The server's main object. Each connection gets its own.
class Api extends RpcTarget {
  #stats = { chunks: 0, bytes: 0, gets: 0, live: { count: 0 } };

  // Returns a stream that counts what is written to it. A stub chunk has
  // `get` called on it and is then disposed, without waiting for the call.
  sink() {
    let stats = this.#stats;
    return new WritableStream({
      write(chunk) {
        stats.chunks++;
        if (chunk instanceof Uint8Array) {
          stats.bytes += chunk.byteLength;
        } else if (typeof chunk === "function") {
          let get = chunk.get();
          chunk[Symbol.dispose]();
          get.then(() => { stats.gets++; }, () => {});
        }
      },
    });
  }

  make(n) {
    return new Item(n, this.#stats.live);
  }

  stats() {
    let { chunks, bytes, gets, live } = this.#stats;
    return { chunks, bytes, gets, live: live.count };
  }
}

// Polls `done` until it returns true, failing after SETTLE_TIMEOUT_MS.
async function settle(what, done) {
  let start = performance.now();
  while (!(await done())) {
    if (performance.now() - start > SETTLE_TIMEOUT_MS) {
      throw new Error(`timed out waiting until ${what}`);
    }
    await sleep(10);
  }
}

// Writes chunks into the server's sink, one after another, for the warmup
// and measured phases. A write completes once flow control lets the next one
// start, so chunks in flight at either end of the measured phase roughly
// cancel out. Then it closes the stream and checks that the server
// received every chunk, and called `get` on each one if they are stubs.
async function stream(api, phases, chunk, { stubChunks = false } = {}) {
  let writer = (await api.sink()).getWriter();
  let start = performance.now();
  let written = 0;
  while (performance.now() - start < phases.warmup) {
    await writer.write(chunk(written));
    written++;
  }
  let measureStart = performance.now();
  let measureFrom = written;
  while (performance.now() - measureStart < phases.measure) {
    await writer.write(chunk(written));
    written++;
  }
  let measured = {
    ops: written - measureFrom,
    seconds: (performance.now() - measureStart) / 1000,
  };
  await writer.close();
  await settle("server received every chunk", async () => {
    let stats = await api.stats();
    return stats.chunks === written && (!stubChunks || stats.gets === written);
  });
  return measured;
}

// Keeps CALLS_IN_FLIGHT create-call-release cycles running for the warmup
// and measured phases, then checks that the server released every item.
async function calls(api, phases) {
  let completed = 0;
  let stop = false;
  let workers = Array.from({ length: CALLS_IN_FLIGHT }, async (_, worker) => {
    for (let i = worker; !stop; i += CALLS_IN_FLIGHT) {
      let item = api.make(i);
      let get = item.get();
      item[Symbol.dispose]();
      let n = await get;
      if (n !== i) throw new Error(`get() returned ${n}, expected ${i}`);
      completed++;
    }
  });
  await sleep(phases.warmup);
  let measureStart = performance.now();
  let measureFrom = completed;
  await sleep(phases.measure);
  let measured = {
    ops: completed - measureFrom,
    seconds: (performance.now() - measureStart) / 1000,
  };
  stop = true;
  await Promise.all(workers);
  await settle("server released every item", async () => (await api.stats()).live === 0);
  return measured;
}

async function client(url, workload, phases) {
  let api = newWebSocketRpcSession(url);
  let measured, rate, unit;
  switch (workload) {
    case "bulk":
      measured = await stream(api, phases, () => new Uint8Array(64 * 1024).fill(0x5a));
      rate = measured.ops * 64 * 1024 / 1e6 / measured.seconds;
      unit = "MB/s";
      break;
    case "small":
      measured = await stream(api, phases, () => new Uint8Array(64).fill(0x5a));
      rate = measured.ops / measured.seconds;
      unit = "chunks/s";
      break;
    case "caps-stream": {
      let live = { count: 0 };
      measured = await stream(api, phases, (i) => new Item(i, live), { stubChunks: true });
      await settle("client items released", async () => live.count === 0);
      rate = measured.ops / measured.seconds;
      unit = "caps/s";
      break;
    }
    case "caps-call":
      measured = await calls(api, phases);
      rate = measured.ops / measured.seconds;
      unit = "caps/s";
      break;
    default:
      throw new Error(`unknown workload: ${workload}`);
  }
  console.log(JSON.stringify({ ...measured, rate, unit }));
  api[Symbol.dispose]();
}

let [mode, ...args] = process.argv.slice(2);
if (mode === "serve" && args.length === 1) {
  let server = await serve(() => new Api(), args[0]);
  console.log(`LISTENING ${server.address().port}`);
} else if (mode === "client" && args.length === 4) {
  let [url, workload, warmup, measure] = args;
  await client(url, workload, { warmup: warmup * 1000, measure: measure * 1000 });
} else {
  console.error("usage: peer.mjs serve <host> | peer.mjs client <url> <workload> <warmup> <measure>");
  process.exit(1);
}
