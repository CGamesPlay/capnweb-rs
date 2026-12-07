# cgamesplay-capnweb

A Rust implementation of [Cap'n Web](https://github.com/cloudflare/capnweb), wire-compatible with the JavaScript library. This is an independent project, not affiliated with Cloudflare.

- [`cgamesplay-capnweb`](capnweb): the core crate. It runs RPC sessions over any transport and performs no IO itself.
- [`cgamesplay-capnweb-axum`](axum): an axum endpoint that serves both HTTP batch and WebSocket sessions.
- [`cgamesplay-capnweb-reqwest`](reqwest): an HTTP batch client using reqwest.
- [`cgamesplay-capnweb-tungstenite`](tungstenite): a WebSocket client using tokio-tungstenite.

The client crates need a TLS feature to connect to `wss://` and `https://` URLs:

| Crate | Feature | TLS library | Trusted roots |
|---|---|---|---|
| tungstenite | `rustls` | rustls | Mozilla's, compiled in (webpki-roots) |
| tungstenite | `rustls-native-certs` | rustls | The OS trust store |
| tungstenite | `native-tls` | The platform's (OpenSSL, Secure Transport, SChannel) | The OS trust store |
| reqwest | `rustls` | rustls | The OS trust store (rustls-platform-verifier) |
| reqwest | `native-tls` | The platform's (OpenSSL, Secure Transport, SChannel) | The OS trust store |

If `native-tls` is enabled together with a rustls feature, `native-tls` is used.

Given a server implementing this TypeScript API:

```ts
export interface User {
  id: string;
  name: string;
}

export interface Api {
  authenticate(sessionToken: string): Promise<User>;
  getFriendIds(userId: string): Promise<string[]>;
  getUserName(userId: string): Promise<string>;
}
```

A client can look up the name of each of the user's friends in a single round trip. The user's `id` is passed on before `authenticate` has returned, and `map` runs on the server, pairing each friend's ID with their name:

```rust
let user = api.call("authenticate", ("cookie-123",));
let friend_ids = api.call("getFriendIds", (user.get("id"),));
let friends = friend_ids.map(|id| (id.clone(), api.call("getUserName", (id,))));
let friends = friends.await?; // [[id, name], ...]
```

## Code generation

[`@cgamesplay/capnweb-codegen-rs`](codegen) generates typed Rust bindings from an API's TypeScript interfaces. For the `Api` above, it generates a handle type `Api` for calling the API and a trait `ApiServer` for implementing it.

A client wraps its stub on the server's main object in an `Api`. Methods take and return typed promises, and a result's fields can be pipelined through `pipeline`:

```rust
let api = Api::from(stub);
let user = api.authenticate("cookie-123");
let friend_ids = api.get_friend_ids(user.pipeline.id());
let friends = friend_ids.map(|id| (id.clone(), api.get_user_name(id)));
let friends: Vec<(String, String)> = friends.await?;
```

A server implements `ApiServer`, and `Api::new` turns the implementation into an `Api` that can be offered as a session's main object:

```rust
struct MyApi;

impl ApiServer for MyApi {
    async fn authenticate(&self, session_token: String) -> Result<User> {
        if session_token != "cookie-123" {
            return Err(Error::msg("invalid session").into());
        }
        Ok(User { id: "u1".into(), name: "Ann".into() })
    }

    async fn get_friend_ids(&self, _user_id: String) -> Result<Vec<String>> {
        Ok(vec!["u2".into(), "u3".into()])
    }

    async fn get_user_name(&self, user_id: String) -> Result<String> {
        Ok(format!("User {user_id}"))
    }
}

let main: Stub = Api::new(MyApi).into();
```

## Performance

If you are concerned about performance, you should probably be using [Cap'n Proto](https://capnproto.org/) instead of Cap'n Web. That said, this crate is at least as fast as the JS library in benchmarking scenarios. Representative results, as the median of 3 runs on an 8-core AMD EPYC Genoa VM:

| Workload | RTT | Rust to Rust | JS to JS | Speedup |
|---|---|---|---|---|
| Calls that return a capability | 1 ms | 36,347 caps/s | 11,217 caps/s | 3.2x |
| Streaming capabilities | 100 ms | 37,946 caps/s | 11,415 caps/s | 3.3x |
| Streaming 64-byte chunks | 1 ms | 57,156 chunks/s | 33,651 chunks/s | 1.7x |
| Streaming 64 KiB chunks | 1 ms | 292 MB/s | 67.5 MB/s | 4.3x |
| Streaming 64 KiB chunks | 100 ms | 29.8 MB/s | 29.6 MB/s | 1.0x |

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
argc codegen # regenerate the bindings in codegen-fixture
argc check   # format, lint, build docs, and run all tests
argc ci      # the same checks, without formatting; CI runs this
argc bench   # run the benchmarks; see `argc bench --help`
```

The benchmarks emulate network latency and bandwidth limits with `tc netem` between two network namespaces, so they need Linux and passwordless sudo.

## Releasing

The four crates and the codegen package share one version. To release, run the Release workflow on `main` from the Actions tab, or:

```sh
gh workflow run release.yml -f dry-run=true  # show the bump in the "git diff" step without pushing it
gh workflow run release.yml
```

The workflow picks the version from CHANGELOG.md's Unreleased section: a `### Breaking` entry bumps the breaking component (the minor version, before 1.0), `### Added` bumps the minor version (the patch version, before 1.0), and anything else bumps the patch version. It runs CI and `cargo semver-checks` on the bumped tree, then commits "Release vX.Y.Z" on `main`, tags it, and pushes both at once, so nothing is pushed if a check fails or `main` has moved. It then publishes the crates in dependency order, followed by the npm package, skipping any version already published, so a failed publish can be retried with "Re-run failed jobs".

To preview the bump locally, run `argc release-prepare`; it prints the version and leaves the changes uncommitted.

## Layout

- `capnweb/`: the `cgamesplay-capnweb` core crate. Runtime-agnostic; performs no IO.
- `axum/`, `reqwest/`, `tungstenite/`: the transport crates.
- `dev/interop/`: test-only harness that runs the JS implementation as a peer for compatibility tests.
- `dev/bench/`: throughput benchmarks of every pairing of Rust and JS sender and receiver.
- `codegen/`: the `@cgamesplay/capnweb-codegen-rs` npm package, which generates typed Rust bindings from TypeScript interfaces.
- `dev/codegen-fixture/`: test-only crate that checks the generated bindings against a JS peer.
