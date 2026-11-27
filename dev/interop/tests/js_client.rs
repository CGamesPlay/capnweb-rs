//! The JS client suite, `client.test.mjs`, against the Rust peer.

use std::path::Path;
use std::process::Command;

use cgamesplay_capnweb_interop::RustPeer;

#[tokio::test(flavor = "multi_thread")]
async fn the_js_client_suite_passes_against_the_rust_peer() {
    let peer = RustPeer::start().await;
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("client.test.mjs");
    let output = tokio::task::spawn_blocking(move || {
        Command::new("node")
            .arg("--test")
            .arg("--test-timeout=10000")
            .arg(script)
            .env("RPC_URL", format!("http://127.0.0.1:{}/api", peer.port))
            .output()
            .expect("failed to start node")
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "the JS client suite failed (did you run `argc setup`?):\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
