//! HTTP batch sessions between the reqwest client and the axum endpoint.

mod common;

use cgamesplay_capnweb_reqwest::batch;
use common::*;

#[tokio::test]
async fn calls_and_pipelined_calls_share_one_request() {
    let server = Server::start().await;
    let request = reqwest::Client::new().post(format!("{}/rpc", server.url));
    let (sum, square, late) = batch(request, |api| async move {
        let counter = api.call("makeCounter", (1.0,));
        let sum = counter.call("plus", (2.0,));
        let square = api.call("square", (3.0,));
        let (sum, square) = tokio::join!(sum.into_future(), square.into_future());
        (sum, square, api.call("square", (4.0,)).await)
    })
    .await;
    assert_eq!((sum, square), (Ok(num(3.0)), Ok(num(9.0))));
    assert_eq!(late.unwrap_err().message, "Batch RPC request ended.");
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn a_failed_request_rejects_calls() {
    let server = Server::start().await;
    let request = reqwest::Client::new().post(format!("{}/missing", server.url));
    let result = batch(
        request,
        |api| async move { api.call("square", (3.0,)).await },
    )
    .await;
    assert_eq!(
        result.unwrap_err().message,
        "RPC request failed: 404 Not Found"
    );
}

#[tokio::test]
async fn the_endpoint_rejects_other_methods() {
    let server = Server::start().await;
    let response = reqwest::get(format!("{}/rpc", server.url)).await.unwrap();
    assert_eq!(response.status(), 405);
}

// As in JS, calls nobody waits for are still sent.
#[tokio::test]
async fn only_a_batch_with_calls_makes_a_request() {
    let server = Server::start().await;
    let request = || reqwest::Client::new().post(format!("{}/rpc", server.url));
    assert_eq!(batch(request(), |_api| async { 7 }).await, 7);
    assert_eq!(server.requests(), 0);
    batch(request(), |api| async move {
        drop(api.call("makeCounter", (1.0,)));
    })
    .await;
    assert_eq!(server.requests(), 1);
}

#[tokio::test]
async fn a_bad_message_gets_the_abort_in_reply() {
    let server = Server::start().await;
    let response = reqwest::Client::new()
        .post(format!("{}/rpc", server.url))
        .body("[\"bogus\"]")
        .send()
        .await
        .unwrap();
    let body = response.text().await.unwrap();
    assert!(
        body.starts_with("[\"abort\",[\"error\",\"TypeError\""),
        "{body}"
    );
}

// Tokio makes a task that has used up its budget yield, waking it only once
// the poll returns; the batch must not mistake that for the app being idle.
#[tokio::test]
async fn an_app_that_exhausts_its_budget_still_runs() {
    let server = Server::start().await;
    let request = reqwest::Client::new().post(format!("{}/rpc", server.url));
    let result = batch(request, |api| async move {
        for _ in 0..1000 {
            tokio::task::consume_budget().await;
        }
        api.call("square", (3.0,)).await
    })
    .await;
    assert_eq!(result, Ok(num(9.0)));
}
