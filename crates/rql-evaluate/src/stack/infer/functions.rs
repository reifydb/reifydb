// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_plan::instruction::CompiledFunction;

#[derive(Clone, Default)]
pub(crate) struct Functions(Vec<CompiledFunction>);

impl Functions {
	pub(crate) fn define(&mut self, function: CompiledFunction) {
		self.0.retain(|known| known.name.text() != function.name.text());
		self.0.push(function);
	}

	pub(crate) fn find(&self, name: &str) -> Option<&CompiledFunction> {
		self.0.iter().find(|known| known.name.text() == name)
	}

	pub(crate) fn as_slice(&self) -> &[CompiledFunction] {
		&self.0
	}
}

impl PartialEq for Functions {
	fn eq(&self, other: &Self) -> bool {
		self.0.len() == other.0.len()
			&& self.0.iter().zip(&other.0).all(|(left, right)| Arc::ptr_eq(&left.body, &right.body))
	}
}
