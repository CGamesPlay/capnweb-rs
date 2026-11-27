//! Call results reach the caller without being copied, unless something
//! else still holds them.
//!
//! Copies are counted as allocations of exactly [`SIZE`] bytes, the size of
//! the bytes a target returns. The size is a multiple of 3, so that decoding
//! its base64 allocates exactly that much, and is not near a power of two, so
//! that no growing buffer passes through it. The count is per thread, which
//! covers both sessions of a [`Harness`] because [`run`] runs everything on
//! the test's thread.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use cgamesplay_capnweb::js::Bytes;
use cgamesplay_capnweb::{Error, Result, Stub, Target, Value};
use common::*;

const SIZE: usize = 300_003;

struct CountingAllocator;

thread_local! {
    static COPIES: Cell<usize> = const { Cell::new(0) };
}

#[expect(
    unsafe_code,
    reason = "a global allocator can only be written with unsafe"
)]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() == SIZE {
            COPIES.with(|copies| copies.set(copies.get() + 1));
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// The number of buffers of [`SIZE`] bytes allocated on this thread so far.
fn copies() -> usize {
    COPIES.with(Cell::get)
}

/// Returns a new buffer of [`SIZE`] bytes from `bytes`.
struct Source;

impl Target for Source {
    async fn call(&self, method: &str, _args: Vec<Value>) -> Result<Value> {
        match method {
            "bytes" => Ok(Value::Bytes(Bytes {
                data: vec![7; SIZE],
                kind: None,
            })),
            _ => Err(Error::no_such_method(method).into()),
        }
    }
}

fn expect_bytes(result: Result<Value>) -> Vec<u8> {
    match result {
        Ok(Value::Bytes(bytes)) => bytes.data,
        other => panic!("expected bytes, got {other:?}"),
    }
}

#[test]
fn awaiting_a_local_result_moves_it() {
    run(|_| async move {
        let source = Stub::new(Source);
        let before = copies();
        let data = expect_bytes(source.call("bytes", ()).await);
        assert_eq!(data.len(), SIZE);
        assert_eq!(copies() - before, 1, "only the target allocates");
    });
}

#[test]
fn awaiting_a_remote_result_moves_it() {
    run(|spawner| async move {
        let harness = Harness::new(&spawner, Stub::new(Source));
        let before = copies();
        let data = expect_bytes(harness.stub.call("bytes", ()).await);
        assert_eq!(data.len(), SIZE);
        assert_eq!(
            copies() - before,
            2,
            "only the target and the decoder allocate"
        );
    });
}

#[test]
fn a_result_with_another_holder_is_copied_for_each() {
    run(|_| async move {
        let source = Stub::new(Source);
        let before = copies();
        let first = source.call("bytes", ());
        let second = first.clone();
        let first = expect_bytes(first.await);
        let second = expect_bytes(second.await);
        assert_eq!(first, second);
        assert_eq!(
            copies() - before,
            2,
            "the target allocates and the first await copies"
        );
    });
}
