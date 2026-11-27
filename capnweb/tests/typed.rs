//! Typed promises, through hand-written types of the shape code generated
//! from an API declaration has, over `TestTarget`.

mod common;

use cgamesplay_capnweb::typed::{self, Arg, FromPromise, Pipelined};
use cgamesplay_capnweb::{Promise, Stub};
use common::*;
use serde::{Deserialize, Serialize};

struct Calculator(Stub);

impl Calculator {
    fn square(&self, i: impl Arg<f64>) -> typed::Promise<f64> {
        typed::Promise::from_promise(self.0.call("square", (i,)))
    }

    fn make_counter(&self, i: f64) -> typed::Promise<Counter> {
        typed::Promise::from_promise(self.0.call("makeCounter", (i,)))
    }

    fn generate_fibonacci(&self, n: f64) -> typed::Promise<Vec<f64>> {
        typed::Promise::from_promise(self.0.call("generateFibonacci", (n,)))
    }

    fn return_null(&self) -> typed::Promise<Option<f64>> {
        typed::Promise::from_promise(self.0.call("returnNull", ()))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct Counter(Stub);

struct CounterPipeline(Promise);

impl FromPromise for CounterPipeline {
    fn from_promise(promise: Promise) -> CounterPipeline {
        CounterPipeline(promise)
    }
}

impl Pipelined for Counter {
    type Pipeline = CounterPipeline;
}

impl CounterPipeline {
    fn increment(&self, amount: f64) -> typed::Promise<f64> {
        typed::Promise::from_promise(self.0.call("increment", (amount,)))
    }
}

#[test]
fn rejects_a_result_of_the_wrong_type() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let calculator = Calculator(harness.stub.clone());
        let counter: typed::Promise<f64> =
            typed::Promise::from_promise(calculator.make_counter(1.0).into_promise());
        let err = counter.await.unwrap_err();
        assert_eq!(err.name, "TypeError", "{err}");
    });
}

#[test]
fn pipelines_a_call_on_an_unresolved_capability() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let calculator = Calculator(harness.stub.clone());
        let counter = calculator.make_counter(4.0);
        let first = counter.pipeline.increment(1.0);
        let second = counter.pipeline.increment(4.0);
        assert_eq!(first.await.unwrap(), 5.0);
        assert_eq!(second.await.unwrap(), 9.0);
        // Only the two increments were fetched, not the counter itself.
        assert_eq!(harness.logged("c>s", "pull").len(), 2, "{:?}", harness.log);
    });
}

#[test]
fn maps_where_the_result_is() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(TestTarget));
        let calculator = Calculator(harness.stub.clone());
        let pairs = calculator
            .generate_fibonacci(4.0)
            .map(|n| (n.clone(), true, calculator.square(n)));
        let pairs: Vec<(f64, bool, f64)> = pairs.await.unwrap();
        assert_eq!(
            pairs,
            [
                (0.0, true, 0.0),
                (1.0, true, 1.0),
                (1.0, true, 1.0),
                (2.0, true, 4.0),
            ]
        );
        // The squares were computed by the server: one remap, one pull.
        assert_eq!(harness.logged("c>s", "pull").len(), 1, "{:?}", harness.log);
        let none = calculator.return_null().map(|n| calculator.square(n));
        assert_eq!(none.await.unwrap(), None);
    });
}
