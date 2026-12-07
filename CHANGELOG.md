# Changelog

Every published package (the cgamesplay-capnweb crates and
@cgamesplay/capnweb-codegen-rs) shares one version, and this file covers them
all. Add an entry under Unreleased in the same commit as any user-visible
change, under `### Breaking`, `### Added` or `### Fixed`. A breaking entry
should indicate how to migrate. The release workflow turns Unreleased into the
release's section.

## Unreleased

## 0.3.2 - 2026-12-07

### Added

- TLS features: `rustls-native-certs` (rustls with the OS trust store) and
  `native-tls` on `cgamesplay-capnweb-tungstenite`, and `native-tls` on
  `cgamesplay-capnweb-reqwest`. Each crate's docs list its TLS features.

## 0.3.1 - 2026-12-05

### Added

- WebSocket keepalive, off by default: `cgamesplay_capnweb_tungstenite::connect_with`
  and `cgamesplay_capnweb_axum::handle_with` take `Options`, and
  `Options::keepalive(interval, timeout)` pings a silent peer and ends the
  session if it stays silent, failing pending calls with
  `ErrorKind::Disconnected`. The client reports this as the new
  `ConnectionError::TimedOut`.

## 0.3.0 - 2026-11-30

### Breaking

- Generated code spells a TS member named `released` as `released_`, as it
  already does for `clone`. Rename its uses and implementations.

### Added

- Generated `*Server` traits have a `released` method, called when the last
  stub for the served object is dropped. The default does nothing.

## 0.2.0 - 2026-11-30

### Breaking

- `Target` is no longer implemented for `Arc<T>`. It let two `Stub::new` calls
  share one object, which then saw two releases. Clone the `Stub` instead.

### Added

- `Target::released` is called when the last stub for a target is dropped, even
  while calls on it are still running, so a call can wait for the release.

### Fixed

- A second WebSocket send error no longer panics the tungstenite connection
  task (and with it `Connection::closed`).
- `Session::run` no longer uses its outgoing sink again after the sink fails.
- The cgamesplay-capnweb crate page shows the crate's own README.

## 0.1.0 - 2026-11-28

Initial release.
