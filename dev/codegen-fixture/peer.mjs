// Serves FixtureApi (protocol/fixture.ts) at /api on an ephemeral port, then
// prints "LISTENING <port>" on stdout.
import { RpcTarget } from "capnweb";
import { serve } from "../interop/js-peer.mjs";

class Counter extends RpcTarget {
  #value;

  constructor(value) {
    super();
    this.#value = value;
  }

  get value() {
    return this.#value;
  }

  increment(by = 1) {
    this.#value += by;
    return this.#value;
  }

  clone() {
    return new Counter(this.#value);
  }
}

class Lease extends RpcTarget {
  #released;

  constructor(released) {
    super();
    this.#released = released;
  }

  [Symbol.dispose]() {
    this.#released.value = true;
  }
}

class FixtureApi extends RpcTarget {
  #rust;
  #released = { value: false };

  // Returns the Rust peer's main object, which exists once the session does.
  constructor(rust) {
    super();
    this.#rust = rust;
  }

  echoItem(item) {
    return item;
  }

  echoJsTypes(values) {
    const classes = {
      at: Date,
      pattern: RegExp,
      url: URL,
      error: Error,
      scores: Map,
      tags: Set,
      blob: Blob,
      headers: Headers,
      request: Request,
      response: Response,
    };
    for (const [field, cls] of Object.entries(classes)) {
      if (!(values[field] instanceof cls)) throw new TypeError(`${field} is not a ${cls.name}`);
    }
    if (typeof values.big !== "bigint") throw new TypeError("big is not a bigint");
    return values;
  }

  describe(shape) {
    switch (shape.kind) {
      case "circle":
        return `circle of radius ${shape.radius}`;
      case "square":
        return `square of side ${shape.side}${shape.label === undefined ? "" : ` labeled ${shape.label}`}`;
      case "point":
      case "dot":
        return shape.kind;
    }
  }

  area(shape) {
    if (shape.kind !== "square") return { ok: false, error: `${shape.kind}s are not supported` };
    return { ok: true, value: shape.side * shape.side };
  }

  pick(source) {
    return source === "defaults" ? { profile: "default" } : "defaults";
  }

  apply(ops) {
    return ops.map((op) => (op[0] === "set" ? ["delete", op[1]] : ["set", op[1], null]));
  }

  stdin(input) {
    return input === "stream" ? "stream" : `${input.length} bytes`;
  }

  sizes() {
    return [
      { id: "a", size: 1 },
      { id: "b", size: 2 },
    ];
  }

  makeCounter(start) {
    return new Counter(start);
  }

  watchCounter(start) {
    return { view: new Counter(start), label: `from ${start}` };
  }

  bump(counter) {
    return counter.increment();
  }

  bumpLimited(counter) {
    return counter.increment(10);
  }

  async listen(listener, events) {
    for (const event of events) await listener.notify(event);
  }

  callSquare(square, n) {
    return square(n);
  }

  squarer() {
    return (n) => n * n;
  }

  numbers(n) {
    return ReadableStream.from(Array.from({ length: n }, (_, i) => i));
  }

  lease() {
    return new Lease(this.#released);
  }

  leaseReleased() {
    return this.#released.value;
  }

  async askRust(name) {
    const rust = this.#rust();
    return `${await rust.greet(name)} (${await rust.version})`;
  }

  async rustFindsUndefined(key) {
    return (await this.#rust().find(key)) === undefined;
  }

  fail(message) {
    throw new RangeError(message);
  }
}

const server = await serve((rust) => new FixtureApi(rust));
console.log(`LISTENING ${server.address().port}`);
