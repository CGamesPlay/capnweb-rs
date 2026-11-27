//! Applying a mapper function, as sent in a `remap` expression, to a value.

use std::convert::Infallible;
use std::sync::Arc;

use crate::Result;
use crate::hook::Hook;
use crate::session::SessionLink;
use crate::stub::{Args, Promise, Ref, Stub};
use crate::value::{Error, Value};
use crate::wire::{Capture, Expr, WireRef};

/// A mapper function: instructions whose references index the mapper's
/// input (0), its captures (-1 is `captures[0]`), and the results of earlier
/// instructions (1 is the first).
pub(crate) struct Mapper {
    pub(crate) captures: Vec<Hook>,
    pub(crate) instructions: Arc<[Expr]>,
    /// The session that received the mapper from its peer, which runs the
    /// local calls the mapper makes. A local mapper's calls run only if
    /// their results are awaited, like any other local call.
    pub(crate) session: Option<Arc<SessionLink>>,
}

impl Mapper {
    /// Checks that `instructions` are not empty, and that each refers only
    /// to the input, the first `captures` captures, and earlier results.
    pub(crate) fn validate(instructions: &[Expr], captures: usize) -> Result<()> {
        if instructions.is_empty() {
            return Err(Error::new("Error", "Invalid empty mapper function.").into());
        }
        for (i, instruction) in instructions.iter().enumerate() {
            validate_value(instruction, i, captures)?;
        }
        Ok(())
    }

    /// Applies the mapper to `value`: to each element of an array, not at
    /// all to null or undefined, and otherwise once.
    pub(crate) fn apply(&self, value: Value) -> Hook {
        let result = match value {
            Value::Array(items) => Value::Array(
                items
                    .into_iter()
                    .map(|item| self.apply_once(item))
                    .collect(),
            ),
            value @ (Value::Null | Value::Undefined) => value,
            value => self.apply_once(value),
        };
        Hook::from_value(result)
    }

    fn apply_once(&self, input: Value) -> Value {
        let mut variables = vec![into_hook(input)];
        let (last, body) = self.instructions.split_last().expect("validated");
        for instruction in body {
            let value = self.evaluate(instruction.clone(), &variables);
            variables.push(into_hook(value));
        }
        self.evaluate(last.clone(), &variables)
    }

    fn evaluate(&self, value: Expr, variables: &[Hook]) -> Value {
        let Ok(value) =
            value.try_into_value(&mut |r| Ok::<_, Infallible>(self.evaluate_ref(r, variables)));
        value
    }

    fn evaluate_ref(&self, r: WireRef, variables: &[Hook]) -> Ref {
        let variable = |id: i64| match usize::try_from(id) {
            Ok(i) => variables[i].clone(),
            Err(_) => self.captures[(-id - 1) as usize].clone(),
        };
        let promise = !matches!(r, WireRef::Import(_));
        let hook = match r {
            WireRef::Import(r) | WireRef::Pipeline(r) => {
                let hook = variable(r.id);
                let path = r.path.unwrap_or_default();
                match r.args {
                    Some(args) => {
                        let args = args.into_iter().map(|arg| self.evaluate(arg, variables));
                        hook.call(path, Args::Values(args.collect()))
                    }
                    None if path.is_empty() && !promise => hook,
                    None => hook.get(path),
                }
            }
            WireRef::Remap(remap) => {
                let captures = remap
                    .captures
                    .iter()
                    .map(|capture| match capture {
                        Capture::Import(id) => variable(*id),
                        Capture::Export(_) => unreachable!("validated"),
                    })
                    .collect();
                let mapper = Mapper {
                    captures,
                    instructions: remap.instructions.into(),
                    session: self.session.clone(),
                };
                variable(remap.id).map(remap.path, mapper)
            }
            _ => unreachable!("validated"),
        };
        if let (Some(session), Hook::Pending(pending)) = (&self.session, &hook) {
            session.track(pending.clone());
        }
        if promise {
            Ref::Promise(Promise::from_hook(hook))
        } else {
            Ref::Stub(Stub::from_hook(hook))
        }
    }
}

/// The hook for a mapper variable: a reference's own hook, or a payload.
fn into_hook(value: Value) -> Hook {
    match value {
        Value::Ref(Ref::Stub(stub)) => stub.hook,
        value => Hook::from_value(value),
    }
}

/// Validates the references in an instruction that has `defined` earlier
/// results available.
fn validate_value(value: &Expr, defined: usize, captures: usize) -> Result<()> {
    value.try_for_each_ref(&mut |r| validate_ref(r, defined, captures))
}

fn validate_ref(r: &WireRef, defined: usize, captures: usize) -> Result<()> {
    let check = |id: i64| {
        let ok = match usize::try_from(id) {
            Ok(i) => i <= defined,
            Err(_) => id.unsigned_abs() as usize <= captures,
        };
        if ok {
            Ok(())
        } else {
            Err(Box::new(Error::new(
                "Error",
                format!("no such mapper variable: {id}"),
            )))
        }
    };
    match r {
        WireRef::Import(r) | WireRef::Pipeline(r) => {
            check(r.id)?;
            for arg in r.args.iter().flatten() {
                validate_value(arg, defined, captures)?;
            }
            Ok(())
        }
        WireRef::Remap(remap) => {
            check(remap.id)?;
            for capture in &remap.captures {
                match capture {
                    Capture::Import(id) => check(*id)?,
                    Capture::Export(_) => return Err(cannot_export()),
                }
            }
            Mapper::validate(&remap.instructions, remap.captures.len())
        }
        WireRef::Export(_) | WireRef::Promise(_) => Err(cannot_export()),
        r @ (WireRef::Writable(_) | WireRef::Readable(_)) => Err(Box::new(Error::type_error(
            format!("unsupported expression: {}", Expr::Ref(r.clone()).to_text()),
        ))),
    }
}

fn cannot_export() -> Box<Error> {
    Box::new(Error::new(
        "Error",
        "A mapper function cannot refer to exports.",
    ))
}
