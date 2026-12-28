// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	error::EvaluateError,
	memory::Held,
	stack::{Variable, callee::Callee},
};

#[derive(Debug, Clone)]
pub(crate) enum ScopeKind {
	Block,
	Call(Option<Callee>),
	InQuery(Callee),
}

#[derive(Debug, Clone)]
pub(crate) struct VariableBinding {
	pub(crate) variable: Variable,
	pub(crate) mutable: bool,
	pub(crate) _held: Held,
}

#[derive(Debug, Clone)]
struct Scope {
	kind: ScopeKind,
	variables: HashMap<String, VariableBinding>,
}

impl Scope {
	fn callee(&self) -> Option<&Callee> {
		match &self.kind {
			ScopeKind::Call(callee) => callee.as_ref(),
			ScopeKind::InQuery(callee) => Some(callee),
			ScopeKind::Block => None,
		}
	}
}

#[derive(Debug, Clone)]
pub(crate) struct Scopes(Vec<Scope>);

impl Scopes {
	pub(crate) fn new() -> Self {
		let mut scopes = Self(Vec::new());
		scopes.enter(ScopeKind::Call(None));
		scopes
	}

	pub(crate) fn enter(&mut self, kind: ScopeKind) {
		self.0.push(Scope {
			kind,
			variables: HashMap::new(),
		});
	}

	pub(crate) fn enter_call(&mut self, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
		self.refuse_running(&callee, call)?;
		self.enter(ScopeKind::Call(Some(callee)));
		Ok(())
	}

	pub(crate) fn enter_query_call(&mut self, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
		self.refuse_running(&callee, call)?;
		self.enter(ScopeKind::InQuery(callee));
		Ok(())
	}

	fn refuse_running(&self, callee: &Callee, call: &Fragment) -> Result<(), ValueError> {
		let running = self.0.iter().filter_map(Scope::callee).skip_while(|running| !running.is_same(callee));
		let mut path: Vec<String> = running.map(|running| running.name().to_string()).collect();
		if path.is_empty() {
			return Ok(());
		}
		path.push(callee.name().to_string());
		Err(EvaluateError::StillRunning {
			kind: callee.kind(),
			name: callee.name().to_string(),
			path,
			fragment: call.clone(),
		}
		.into())
	}

	pub(crate) fn query_depth(&self) -> usize {
		self.0.iter().filter(|scope| matches!(scope.kind, ScopeKind::InQuery(_))).count()
	}

	pub(crate) fn exit(&mut self) -> bool {
		self.0.len() > 1 && self.0.pop().is_some()
	}

	pub(crate) fn exit_keeping_new_names(&mut self) -> bool {
		if self.0.len() <= 1 {
			return false;
		}
		let Some(left) = self.0.pop() else {
			return false;
		};
		for (name, binding) in left.variables {
			if !matches!(binding.variable, Variable::ForIterator { .. }) && self.get(&name).is_none() {
				self.declare(name, binding);
			}
		}
		true
	}

	pub(crate) fn depth(&self) -> usize {
		self.0.len()
	}

	pub(crate) fn truncate(&mut self, depth: usize) {
		self.0.truncate(depth);
	}

	pub(crate) fn declare(&mut self, name: String, binding: VariableBinding) {
		self.0.last_mut().unwrap().variables.insert(name, binding);
	}

	pub(crate) fn get(&self, name: &str) -> Option<&VariableBinding> {
		self.0[self.first_visible()..].iter().rev().find_map(|scope| scope.variables.get(name))
	}

	pub(crate) fn get_mut(&mut self, name: &str) -> Option<&mut VariableBinding> {
		let first = self.first_visible();
		self.0[first..].iter_mut().rev().find_map(|scope| scope.variables.get_mut(name))
	}

	fn first_visible(&self) -> usize {
		self.0.iter()
			.rposition(|scope| matches!(scope.kind, ScopeKind::Call(_) | ScopeKind::InQuery(_)))
			.unwrap_or(0)
	}
}
