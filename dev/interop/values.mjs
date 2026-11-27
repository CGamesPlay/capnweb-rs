// A corpus of JS values for checking the Rust codec against the JS one.
//
//   node values.mjs encode   prints "<name>\t<serialize(value)>" per corpus entry
//   node values.mjs check    reads "<name>\t<json>" lines on stdin and checks that
//                            deserialize(json) is equivalent to the corpus entry
//
// Cases marked "upstream" are ported from __tests__/index.test.ts in
// https://github.com/cloudflare/capnweb at the pinned capnweb@0.13.1. When
// bumping the version, diff that file's "simple serialization" and "error
// serialization" blocks and port new cases here. Blobs and bodies need a
// session to carry their streams, so they are covered by client.test.mjs and
// tests/rust_client.rs instead. Cases checking JS-only encoder errors
// (unserializable objects, cycles) have no Rust equivalent.
import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { deserialize, serialize } from "capnweb";

const corpus = {};

// Upstream: SERIALIZE_TEST_CASES, used by "can serialize" and "can deserialize".
Object.assign(corpus, {
  number: 123,
  null: null,
  string: "foo",
  true: true,
  object: { foo: 123 },
  nestedObject: { foo: { bar: 123, baz: 456 }, qux: 789 },
  array: [123],
  nestedArray: [[123, 456]],
  arrayInObject: { foo: [123] },
  arraysInObject: { foo: [123], bar: [456, 789] },
  set: new Set([1, 2, "abc", [123]]),
  emptyMap: new Map(),
  map: new Map([[1, "one"], ["two", [2]], [new Date(1234), { nested: true }]]),
  bigint: 123n,
  date: new Date(1234),
  bytes: new TextEncoder().encode("hello!"),
  undefined: undefined,
  error: new Error("the message"),
  typeError: new TypeError("the message"),
  rangeError: new RangeError("the message"),
  inf: Infinity,
  negInf: -Infinity,
  nan: NaN,
  url: new URL("https://example.com/path?q=1"),
  regexp: /foo\d+/gi,
  regexpNoFlags: /^bar$/,
});

// Upstream: "can serialize complex nested structures".
corpus.complexNested = {
  level1: {
    level2: {
      level3: {
        array: [1, 2, { nested: "deep" }],
        date: new Date(5678),
        nullVal: null,
        undefinedVal: undefined,
      },
    },
  },
  top_array: [[1, 2], [3, 4]],
};

// Upstream: the byte-container tests from "can serialize large Uint8Array
// without stack overflow" through "preserves Invalid Date values".
corpus.largeBytes = Uint8Array.from({ length: 200000 }, (_, i) => i & 0xff);
corpus.bytesTrailing61 = new Uint8Array([72, 101, 108, 108, 111, 61]);
corpus.bytesNeedingPadding = new Uint8Array([1, 2, 3, 4, 5]);
corpus.nodeBuffer = Buffer.from("hello!");
corpus.arrayBuffer = new Uint8Array([72, 101, 108, 108, 111]).buffer;
for (let Type of [DataView, Int8Array, Uint8ClampedArray, Int16Array, Uint16Array, Int32Array,
                  Uint32Array, BigInt64Array, BigUint64Array, Float32Array, Float64Array]) {
  // A view at a non-zero offset into a larger buffer: only the visible bytes
  // are sent.
  let elementSize = Type.BYTES_PER_ELEMENT ?? 1;
  let backing = new ArrayBuffer(elementSize * 3 + 1);
  let visible = new Uint8Array(backing, elementSize, elementSize * 2);
  visible.forEach((_, i) => { visible[i] = i + 1; });
  corpus[`view${Type.name}`] = Type === DataView
      ? new DataView(backing, elementSize, elementSize * 2)
      : new Type(backing, elementSize, 2);
}
corpus.uint32LittleEndian = new Uint32Array([0x01020304]);
corpus.invalidDate = new Date(NaN);

// Upstream: "error serialization".
function withProps(err, props) {
  return Object.assign(err, props);
}
class MyError extends Error {
  code = "E_FOO";
  foo = "bar";
}
corpus.errorOwnProps = withProps(new Error("the message"),
    { code: "E_FOO", details: { reason: "x", retries: 3 } });
corpus.errorSubclassFields = new MyError("boom");
corpus.typeErrorWithProps = withProps(new TypeError("t"), { code: 1 });
corpus.errorNestedProps = withProps(new Error("nested"), {
  when: new Date(1234),
  big: 12345678901234567890n,
  bytes: new TextEncoder().encode("hi!"),
  obj: { a: 1, b: [2, 3] },
  inner: new TypeError("inner"),
});
corpus.errorCause = new Error("outer", { cause: new TypeError("inner") });
corpus.errorPrimitiveCause = new Error("oops", { cause: "boom" });
corpus.aggregateError = new AggregateError([new TypeError("a"), new RangeError("b")], "agg");

// Not upstream: key order, numbers JS and Rust format differently, and props
// holding every kind of nested value.
corpus.keyOrder = { z: 1, a: "two", m: null };
corpus.numbers = [0, 1.5, -7, 1e21, 2 ** 60, 1e-7, Number.MAX_SAFE_INTEGER];
corpus.bigintLarge = -123456789012345678901234567890n;
corpus.urlEscapes = new URL("https://example.com/a%20b?q=1#frag");
corpus.errorWithExtras = withProps(
    new TypeError("bad input", { cause: new RangeError("too big") }),
    { code: 42, details: { field: "name", when: new Date(1000) } });
corpus.mapObjectKey = new Map([["k", 1], [{ obj: true }, new Date(0)]]);
corpus.empty = [{}, [], "", new Set(), new Map()];

// Not upstream: Fetch types without bodies.
corpus.headers = new Headers([["b", "2"], ["a", "1"], ["set-cookie", "x"], ["set-cookie", "y"]]);
corpus.request = new Request("https://example.com/r", {
  method: "DELETE",
  headers: { "x-a": "1" },
  redirect: "manual",
  referrerPolicy: "no-referrer",
});
corpus.requestDefaults = new Request("https://example.com/");
corpus.response = new Response(null, { status: 204, statusText: "No Content", headers: { "x-b": "2" } });
corpus.responseDefaults = new Response(null);

// What deserialize gives back where it differs from the input by design.
const expected = {
  // Subclass identity is not sent; the receiver sees a plain Error.
  errorSubclassFields: withProps(new Error("boom"), { code: "E_FOO", foo: "bar" }),
};

// Removes differences that deserialize introduces even for JS-encoded input:
// node returns Buffer for plain bytes, and `cause` comes back enumerable.
function normalize(value) {
  if (value instanceof Error) {
    let props = { ...value };
    if ("cause" in value) props.cause = value.cause;
    if (value instanceof AggregateError) props.errors = value.errors;
    return { error: value.constructor.name, message: value.message, props: normalize(props) };
  }
  if (value instanceof Headers) return { headers: [...value] };
  if (value instanceof Request) {
    let { url, method, redirect, referrerPolicy, body } = value;
    return { url, method, headers: [...value.headers], redirect, referrerPolicy, body };
  }
  if (value instanceof Response) {
    let { status, statusText, body } = value;
    return { status, statusText, headers: [...value.headers], body };
  }
  if (value instanceof Buffer) {
    return new Uint8Array(value);
  }
  if (Array.isArray(value)) return value.map(normalize);
  if (value instanceof Set) return new Set([...value].map(normalize));
  if (value instanceof Map) {
    return new Map([...value].map(([k, v]) => [normalize(k), normalize(v)]));
  }
  if (value && Object.getPrototypeOf(value) === Object.prototype) {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, normalize(v)]));
  }
  return value;
}

async function check() {
  let failures = 0;
  for await (let line of createInterface({ input: process.stdin })) {
    let [name, json] = line.split("\t");
    try {
      assert.ok(name in corpus, `unknown corpus entry ${name}`);
      let want = name in expected ? expected[name] : corpus[name];
      assert.deepStrictEqual(normalize(deserialize(json)), normalize(want));
    } catch (err) {
      failures++;
      console.error(`${name}: ${err.message}`);
    }
  }
  process.exitCode = failures ? 1 : 0;
}

switch (process.argv[2]) {
  case "encode":
    for (let [name, value] of Object.entries(corpus)) {
      console.log(`${name}\t${serialize(value)}`);
    }
    break;
  case "check":
    await check();
    break;
  default:
    console.error("usage: node values.mjs encode|check");
    process.exitCode = 2;
}
