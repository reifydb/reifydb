// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	ptr,
};

use reifydb_rql_plan::instruction::{CompiledFunction, Instruction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::error::EvaluateError;

struct Reached<'a> {
	function: &'a CompiledFunction,
	call: &'a Fragment,
	from: Option<usize>,
}

struct Functions<'a, K> {
	known: K,
	defined: &'a CompiledFunction,
	nested: HashMap<&'a str, Vec<&'a CompiledFunction>>,
}

pub(crate) fn refuse_self_call<'a>(
	function: &'a CompiledFunction,
	known: impl Fn(&str) -> Option<&'a CompiledFunction>,
) -> Result<(), ValueError> {
	let nested = list_nested(function);
	let mut functions = Functions {
		known,
		defined: function,
		nested: HashMap::new(),
	};
	for inner in &nested {
		functions.nested.entry(inner.name.text()).or_default().push(inner);
	}
	functions.check(function)?;
	nested.into_iter().try_for_each(|inner| functions.check(inner))
}

fn list_nested(function: &CompiledFunction) -> Vec<&CompiledFunction> {
	let mut nested = Vec::new();
	let mut bodies = vec![&function.body];
	while let Some(body) = bodies.pop() {
		for instruction in body.iter() {
			match instruction {
				Instruction::DefineFunction(inner) => {
					nested.push(inner);
					bodies.push(&inner.body);
				}
				Instruction::DefineClosure(closure) => bodies.push(&closure.body),
				_ => {}
			}
		}
	}
	nested
}

impl<'a, K: Fn(&str) -> Option<&'a CompiledFunction>> Functions<'a, K> {
	fn check(&self, start: &'a CompiledFunction) -> Result<(), ValueError> {
		let mut seen = HashSet::new();
		let mut reached: Vec<Reached<'a>> = Vec::new();
		let mut caller = start;
		let mut from = None;
		loop {
			for call in caller.calls.iter() {
				for function in self.named(call.text()) {
					let step = Reached {
						function,
						call,
						from,
					};
					if ptr::eq(function, start) {
						return Err(self_call(&reached, step));
					}
					if seen.insert(ptr::from_ref(function)) {
						reached.push(step);
					}
				}
			}
			let next = from.map_or(0, |index| index + 1);
			let Some(step) = reached.get(next) else {
				return Ok(());
			};
			caller = step.function;
			from = Some(next);
		}
	}

	fn named(&self, name: &str) -> impl Iterator<Item = &'a CompiledFunction> {
		let outer = match name == self.defined.name.text() {
			true => Some(self.defined),
			false => (self.known)(name),
		};
		self.nested.get(name).into_iter().flatten().copied().chain(outer)
	}
}

fn self_call(reached: &[Reached<'_>], last: Reached<'_>) -> ValueError {
	let mut path = vec![last.function.name.text().to_string()];
	let mut first = &last;
	while let Some(from) = first.from {
		first = &reached[from];
		path.push(first.function.name.text().to_string());
	}
	path.reverse();
	path.push(first.function.name.text().to_string());
	EvaluateError::FunctionCallsItself {
		name: last.function.name.text().to_string(),
		path,
		fragment: first.call.clone(),
	}
	.into()
}
