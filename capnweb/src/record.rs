//! Recording a mapper function for `map()`.
//!
//! The mapper runs once, on a placeholder for its input. While it runs,
//! every operation on a stub or promise made on this thread is recorded as
//! an instruction instead of being performed.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::hook::{Hook, Op};
use crate::map::Mapper;
use crate::stub::{Args, Promise, Ref};
use crate::value::{Error, Value};
use crate::wire::{Capture, Expr, ImportRef, PathKey, Remap, WireRef};

thread_local! {
    /// The recorders of the mappers running on this thread, innermost last.
    static RECORDING: RefCell<Vec<Arc<Recorder>>> = const { RefCell::new(Vec::new()) };
}

/// Applies `op` to the object at `path`, or records it if a mapper is
/// running on this thread.
pub(crate) fn apply(hook: &Hook, path: Vec<PathKey>, op: Op) -> Hook {
    match current() {
        Some(recorder) => recorder.record(hook, path, op),
        None => op.apply(hook, path),
    }
}

/// Records `mapper` and applies it to `hook`'s value. Inside another
/// mapper, the map is recorded as an instruction of that mapper instead.
pub(crate) fn map<V: serde::Serialize>(hook: &Hook, mapper: impl FnOnce(Promise) -> V) -> Hook {
    let parent = current();
    let subject = parent.as_ref().map(|parent| parent.capture(hook));
    let recorder = Arc::new(Recorder {
        parent: parent.clone(),
        state: Mutex::default(),
    });
    let result = {
        let _running = Running::start(recorder.clone());
        crate::convert::to_value(&mapper(Promise::from_hook(Hook::Variable(
            recorder.clone(),
            0,
        ))))
    };
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            recorder.fail(error);
            Value::Undefined
        }
    };
    let last = recorder.devalue(result);
    let (captures, instructions, failure) = recorder.finish(last);
    if let Some(error) = failure {
        if let Some(parent) = &parent {
            parent.fail(error.clone());
        }
        return Hook::error(error);
    }
    match (parent, subject) {
        (Some(parent), Some(subject)) => {
            let captures = captures
                .into_iter()
                .map(|capture| match capture {
                    Hook::Variable(_, id) => Capture::Import(id),
                    _ => unreachable!("a nested mapper captures its parent's variables"),
                })
                .collect();
            parent.push(Expr::Ref(WireRef::Remap(Box::new(Remap {
                id: subject,
                path: Vec::new(),
                captures,
                instructions,
            }))))
        }
        _ => hook.map(
            Vec::new(),
            Mapper {
                captures,
                instructions: instructions.into(),
                session: None,
            },
        ),
    }
}

/// Whether a mapper is running on this thread.
pub(crate) fn recording() -> bool {
    RECORDING.with(|recording| !recording.borrow().is_empty())
}

fn current() -> Option<Arc<Recorder>> {
    RECORDING.with(|recording| recording.borrow().last().cloned())
}

/// Marks a recorder as running on this thread until dropped.
struct Running;

impl Running {
    fn start(recorder: Arc<Recorder>) -> Running {
        RECORDING.with(|recording| recording.borrow_mut().push(recorder));
        Running
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        RECORDING.with(|recording| recording.borrow_mut().pop());
    }
}

/// The instructions recorded so far for one mapper.
pub(crate) struct Recorder {
    parent: Option<Arc<Recorder>>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// What each capture refers to. A nested mapper captures its parent's
    /// variables.
    captures: Vec<Hook>,
    /// The capture index of each captured object, by identity.
    capture_ids: HashMap<(usize, i64), i64>,
    instructions: Vec<Expr>,
    /// Why the recording cannot be sent, if it cannot.
    failure: Option<Box<Error>>,
}

impl Recorder {
    fn record(self: &Arc<Self>, hook: &Hook, path: Vec<PathKey>, op: Op) -> Hook {
        let id = self.capture(hook);
        let args = match op {
            Op::Get => None,
            Op::Call(Args::Values(args)) => {
                Some(args.into_iter().map(|arg| self.devalue(arg)).collect())
            }
            Op::Call(Args::Encoded(_)) => {
                unreachable!("calls made while recording are not encoded")
            }
            Op::Map(_) => unreachable!("map() is recorded by record::map"),
        };
        self.push(Expr::Ref(WireRef::Pipeline(ImportRef {
            id,
            path: Some(path),
            args,
        })))
    }

    fn push(self: &Arc<Self>, instruction: Expr) -> Hook {
        let mut state = self.state.lock().unwrap();
        state.instructions.push(instruction);
        Hook::Variable(self.clone(), state.instructions.len() as i64)
    }

    /// The variable referring to `hook`, capturing it if it is not one of
    /// this mapper's own.
    fn capture(&self, hook: &Hook) -> i64 {
        let key = match hook {
            Hook::Variable(recorder, id) if std::ptr::eq(&**recorder, self) => return *id,
            Hook::Variable(recorder, id) => (Arc::as_ptr(recorder) as usize, *id),
            hook => (hook.identity(), 0),
        };
        if let Some(id) = self.state.lock().unwrap().capture_ids.get(&key) {
            return *id;
        }
        let capture = match &self.parent {
            Some(parent) => Hook::Variable(parent.clone(), parent.capture(hook)),
            None => hook.clone(),
        };
        let mut state = self.state.lock().unwrap();
        state.captures.push(capture);
        let id = -(state.captures.len() as i64);
        state.capture_ids.insert(key, id);
        id
    }

    fn devalue(&self, value: Value) -> Expr {
        value.into_expr(&mut |r| {
            if matches!(r, Ref::Readable(_)) {
                // A stream cannot be captured: its pipe would have to be
                // created when the mapper runs, once per input.
                self.fail(Box::new(Error::new(
                    "Error",
                    "Cannot send ReadableStream inside a mapper function.",
                )));
            }
            let promise = matches!(r, Ref::Promise(_));
            let r = ImportRef {
                id: self.capture(&r.hook()),
                path: None,
                args: None,
            };
            if promise {
                WireRef::Pipeline(r)
            } else {
                WireRef::Import(r)
            }
        })
    }

    /// Makes the recording fail with `error`, unless it already failed.
    fn fail(&self, error: Box<Error>) {
        self.state.lock().unwrap().failure.get_or_insert(error);
    }

    /// Ends the recording with `last` as the result, returning the captures,
    /// the instructions, and why the recording failed, if it did.
    fn finish(&self, last: Expr) -> (Vec<Hook>, Vec<Expr>, Option<Box<Error>>) {
        let mut state = self.state.lock().unwrap();
        state.instructions.push(last);
        (
            std::mem::take(&mut state.captures),
            std::mem::take(&mut state.instructions),
            state.failure.take(),
        )
    }
}
