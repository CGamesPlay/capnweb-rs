Rust implementation of the [Cap'n Web](https://github.com/cloudflare/capnweb) RPC protocol.

Given a server implementing this TypeScript API:

```ts
interface Api {
  authenticate(sessionToken: string): Promise<{ id: string; name: string }>;
  getUserProfile(userId: string): Promise<{ id: string; bio: string }>;
  getNotifications(userId: string): Promise<string[]>;
}
```

A client holding a [`Stub`] for the server's main object can pass the user's `id` to the later calls before the first has returned:

```rust,ignore
let user = api.call("authenticate", ("cookie-123",));
let profile = api.call("getUserProfile", (user.get("id"),));
let notifications = api.call("getNotifications", (user.get("id"),));
let (user, profile, notifications) = futures::try_join!(
    user.into_future(),
    profile.into_future(),
    notifications.into_future(),
)?;
```
