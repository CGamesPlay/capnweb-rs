# @cgamesplay/capnweb-codegen-rs

Generates typed Rust bindings for a [Cap'n Web](https://github.com/cloudflare/capnweb) API from its TypeScript interfaces. The bindings use the [`cgamesplay-capnweb`](https://crates.io/crates/cgamesplay-capnweb) crate, whose version must match the generator's.

For each interface, the generator writes a handle type for calling it from Rust and a trait for implementing it in Rust. Data types become structs and enums that implement serde's `Serialize` and `Deserialize`.

## Example

Given this TypeScript API:

```ts
export interface User {
  id: string;
  name: string;
}

export interface Api {
  authenticate(sessionToken: string): Promise<User>;
  getFriendIds(userId: string): Promise<string[]>;
}
```

Data types such as `User` become serde types for either side:

```rust
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct User {
    pub id: String,
    pub name: String,
}
```

### Client

With `"client": ["Api"]`, the generator writes a handle for calling `Api`, and a pipelined form of each result for reading its fields before it is known. In abridged form:

```rust
use cgamesplay_capnweb as capnweb;

pub struct Api(capnweb::Stub);

impl Api {
    pub fn authenticate(&self, session_token: impl Arg<String>) -> capnweb::typed::Promise<User>;
    pub fn get_friend_ids(&self, user_id: impl Arg<String>) -> capnweb::typed::Promise<Vec<String>>;
}

impl UserPipeline {
    pub fn id(&self) -> capnweb::typed::Promise<String>;
    pub fn name(&self) -> capnweb::typed::Promise<String>;
}
```

A client wraps its stub on the server's main object in the handle, and can pass one call's result to the next without waiting for it:

```rust
let api = Api::from(stub);
let user = api.authenticate("cookie-123");
let friend_ids = api.get_friend_ids(user.pipeline.id()).await?;
```

### Server

With `"server": ["Api"]`, the generator writes a trait for implementing `Api`, and `Api::new` to serve an implementation. In abridged form:

```rust
use cgamesplay_capnweb as capnweb;

pub trait ApiServer: Send + Sync + 'static {
    async fn authenticate(&self, session_token: String) -> capnweb::Result<User>;
    async fn get_friend_ids(&self, user_id: String) -> capnweb::Result<Vec<String>>;
}

impl Api {
    pub fn new(server: impl ApiServer) -> Api;
}
```

A server implements the trait and offers the result as a session's main object:

```rust
struct MyApi;

impl ApiServer for MyApi {
    // ...
}

let main: capnweb::Stub = Api::new(MyApi).into();
```

### Sides

A root's side applies to the root itself. Other capabilities get theirs from where they appear: one that a method returns keeps the method's side, and one that a method takes as a parameter gets the opposite side. For example, if a client root `Api` has `join(listener: Listener): Promise<Room>`, Rust calls `Room` and implements `Listener`, so the generator writes a handle for `Room` and a `ListenerServer` trait for `Listener`.

## Usage

The TypeScript project must have `capnweb` installed, since the generator recognizes `RpcTarget` and the other capnweb types by their declarations. Describe the bindings in a `codegen.json`; paths in it are relative to the file:

```json
{
  "tsconfig": "protocol/tsconfig.json",
  "client": ["MyApi"],
  "server": ["MyCallbacks"],
  "prune": [],
  "names": {},
  "output": "src/protocol.rs"
}
```

- `tsconfig`: a tsconfig that loads the declarations.
- `client`: interfaces that Rust calls. `server`: interfaces that Rust implements. At least one is required.
- `prune`: types (by name, dotted position such as `MyApi.get.data`, or npm package if scoped or given as a path like `pkg/sub`) to pass untyped, as a `capnweb::Stub` if they are capabilities and a `capnweb::Value` otherwise.
- `names`: Rust names for types, keyed by TypeScript name or dotted position.
- `output`: the Rust file to write.

Then run the generator:

```sh
npx @cgamesplay/capnweb-codegen-rs codegen.json          # write the bindings
npx @cgamesplay/capnweb-codegen-rs --check codegen.json  # fail if they are out of date
```

### Types

JS types that are not plain data map to the crate's types:

| TypeScript | Rust |
| -- | -- |
| `any`, `unknown` | `capnweb::Value` |
| `bigint` | `capnweb::js::BigInt` |
| `Uint8Array` | `capnweb::js::Bytes` |
| `Date`, `RegExp`, `URL` | `capnweb::js::Date`, `RegExp`, `Url` |
| `Error` and its built-in subclasses | `capnweb::Error` |
| `Map<K, V>`, `ReadonlyMap<K, V>` | `capnweb::js::Map<K, V>` |
| `Set<T>`, `ReadonlySet<T>` | `capnweb::js::Set<T>` |
| `Blob`, `Headers`, `Request`, `Response` | `capnweb::js::Blob`, `Headers`, `Request`, `Response` |
| `ReadableStream<T>`, `WritableStream<T>` | `capnweb::ReadableStream`, `WritableStream` |

## Limitations

The generator refuses a type it cannot map, naming the position in the API where it was found. To pass that position untyped, as a `capnweb::Value` or `capnweb::Stub`, add it to `prune`.

- Numbers are `f64`.
- Generic capabilities are refused, including a capability declared inside a generic type. Generic data types are supported.
- Overloaded methods, rest parameters, and methods with more than 8 parameters are refused.
- Tuples with optional or rest elements are refused, as are objects with both an index signature and other properties.
- A union of objects must be decodable by its keys: either a literal property (such as `kind: "circle"`) tags each arm, or no arm has every required key of another.
- A callable capability cannot also have a method named `call`.
