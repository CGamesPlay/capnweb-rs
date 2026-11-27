# cgamesplay-capnweb

A Rust implementation of [Cap'n Web](https://github.com/cloudflare/capnweb), wire-compatible with the JavaScript library. This is an independent project, not affiliated with Cloudflare.

## Differences from the JavaScript library

The protocol does not specify resource limits. The JS library applies configurable defaults; this crate's limits are fixed:

- **Nesting depth.** Messages are limited to 128 levels of JSON nesting, which is `serde_json`'s parser limit. An escaped array uses two levels, so the deepest accepted value is shallower than the JS default of 256.
- **Bigint length.** Bigints are limited to 16384 characters, the same as the JS default.
- **Message size.** The session has no size limit of its own (the JS default is 32 MiB). The transports limit it instead: the axum endpoint accepts HTTP batch bodies up to axum's `DefaultBodyLimit` (2 MB unless overridden), and both WebSocket implementations accept messages up to 64 MiB.

There is no `onSendError` hook. Errors are sent as they are, including any `stack` they carry; errors created in Rust have none.

A call to a stub that refers to a target in the same process (one created in this process, or one of your own stubs passed back by the peer) runs when its promise is first polled, not when it is made. So such calls run in the order they are first awaited, and one whose promise is dropped without being polled never runs.

Dropping the main stub does not end the session, unlike disposing it in JS. The session lasts until it is dropped.

## Development

Requires Rust, node, and [argc](https://github.com/sigoden/argc).

```sh
argc setup   # install the JS capnweb used by the interop tests and benchmarks
argc test    # run all tests
argc check   # format, lint, build docs, and run all tests
argc bench   # run the benchmarks; see `argc bench --help`
```

The benchmarks emulate network latency and bandwidth limits with `tc netem` between two network namespaces, so they need Linux and passwordless sudo.

## Layout

- `capnweb/`: the `cgamesplay-capnweb` core crate. Runtime-agnostic; performs no IO.
- `axum/`, `reqwest/`, `tungstenite/`: the transport crates.
- `dev/interop/`: test-only harness that runs the JS implementation as a peer for compatibility tests.
- `dev/bench/`: throughput benchmarks of every pairing of Rust and JS sender and receiver.
