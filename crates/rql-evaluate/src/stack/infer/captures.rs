// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_rql_plan::instruction::CompiledClosure;
use reifydb_value::error::ValueError;

use crate::{
	memory::HeldMemory,
	stack::{
		ClosureValue, Variable,
		captured::{Captured, CapturedVariable},
		infer::{Typed, sample_variable, typed_variable},
	},
};

#[derive(Clone)]
pub(crate) enum Captures {
	Stored(Captured),
	Typed(Arc<Vec<(String, Typed)>>),
}

impl PartialEq for Captures {
	fn eq(&self, other: &Self) -> bool {
		match (self, other) {
			(Captures::Stored(left), Captures::Stored(right)) => {
				left.len() == right.len()
					&& left.iter().all(|(name, shared)| {
						right.get(name).is_some_and(|other| Arc::ptr_eq(shared, other))
					})
			}
			(Captures::Typed(left), Captures::Typed(right)) => Arc::ptr_eq(left, right),
			_ => false,
		}
	}
}

impl Captures {
	pub(crate) fn none() -> Self {
		Captures::Stored(Captured::new())
	}

	pub(crate) fn scope(&self) -> Result<Vec<(String, Typed)>, ValueError> {
		match self {
			Captures::Stored(captured) => captured
				.iter()
				.map(|(name, shared)| Ok((name.clone(), typed_variable(shared.variable())?)))
				.collect(),
			Captures::Typed(captured) => Ok(captured.as_ref().clone()),
		}
	}
}

#[derive(Default)]
pub(crate) struct MadeClosures(HashMap<(usize, usize), MadeClosure>);

struct MadeClosure {
	def: Arc<CompiledClosure>,
	captured: Vec<Arc<Vec<(String, Typed)>>>,
}

impl MadeClosures {
	pub(crate) fn closure(
		&mut self,
		at: (usize, usize),
		def: &CompiledClosure,
		captured: Vec<(String, Typed)>,
	) -> Typed {
		let made = self.0.entry(at).or_insert_with(|| MadeClosure {
			def: Arc::new(def.clone()),
			captured: Vec::new(),
		});
		let known = made.captured.iter().find(|known| ***known == captured).cloned();
		let captured = known.unwrap_or_else(|| {
			let added = Arc::new(captured);
			made.captured.push(added.clone());
			added
		});
		Typed::Closure {
			def: made.def.clone(),
			captured: Captures::Typed(captured),
		}
	}
}

#[derive(Default)]
pub(crate) struct Samples {
	stored: HashMap<*const CapturedVariable, (Arc<CapturedVariable>, Option<Arc<CapturedVariable>>)>,
	typed: HashMap<*const Vec<(String, Typed)>, (Arc<Vec<(String, Typed)>>, Captured)>,
}

impl Samples {
	pub(crate) fn of(&mut self, captures: &Captures) -> Result<Captured, ValueError> {
		match captures {
			Captures::Stored(captured) => self.of_stored(captured),
			Captures::Typed(captured) => self.of_typed(captured),
		}
	}

	fn of_typed(&mut self, captured: &Arc<Vec<(String, Typed)>>) -> Result<Captured, ValueError> {
		if let Some((_, samples)) = self.typed.get(&Arc::as_ptr(captured)) {
			return Ok(samples.clone());
		}
		let mut samples = Captured::new();
		for (name, typed) in captured.iter() {
			if let Some(variable) = sample_variable(typed, self)? {
				samples.insert(name.clone(), shared_sample(variable));
			}
		}
		self.typed.insert(Arc::as_ptr(captured), (captured.clone(), samples.clone()));
		Ok(samples)
	}

	fn of_stored(&mut self, captured: &Captured) -> Result<Captured, ValueError> {
		let mut pending: Vec<_> = captured.values().map(|shared| (shared.clone(), false)).collect();
		while let Some((shared, is_ready)) = pending.pop() {
			if self.stored.contains_key(&Arc::as_ptr(&shared)) {
				continue;
			}
			let sample = match shared.variable() {
				Variable::Closure(closure) if !is_ready => {
					pending.push((shared.clone(), true));
					pending.extend(closure.captured.values().map(|inner| (inner.clone(), false)));
					continue;
				}
				Variable::Closure(closure) => Some(Variable::Closure(ClosureValue {
					def: closure.def.clone(),
					captured: self.known(&closure.captured),
				})),
				variable => sample_variable(&typed_variable(variable)?, self)?,
			};
			self.stored.insert(Arc::as_ptr(&shared), (shared.clone(), sample.map(shared_sample)));
		}
		Ok(self.known(captured))
	}

	fn known(&self, captured: &Captured) -> Captured {
		captured.iter()
			.filter_map(|(name, shared)| {
				let (_, sample) = self.stored.get(&Arc::as_ptr(shared))?;
				Some((name.clone(), sample.clone()?))
			})
			.collect()
	}
}

fn shared_sample(variable: Variable) -> Arc<CapturedVariable> {
	CapturedVariable::share(variable, &HeldMemory::default())
}
