// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::expression::udf_extract::{Guard, Need};
use reifydb_rql_expression::Expression;
use reifydb_value::fragment::Fragment;

pub(crate) struct BodyStep {
	pub(crate) column: Fragment,
	pub(crate) value: Expression,
	pub(crate) guards: Vec<Guard>,
}

pub(crate) struct Stepped {
	pub(crate) steps: Vec<BodyStep>,
	pub(crate) result: Expression,
}

pub(crate) struct Steps {
	made: Vec<BodyStep>,
	guards: Vec<Guard>,
}

impl Steps {
	pub(crate) fn new() -> Self {
		Self {
			made: Vec::new(),
			guards: Vec::new(),
		}
	}

	pub(crate) fn add(&mut self, value: Expression) -> Fragment {
		let column = Fragment::internal(format!("__let_{}", self.made.len()));
		self.made.push(BodyStep {
			column: column.clone(),
			value,
			guards: self.guards.clone(),
		});
		column
	}

	pub(crate) fn enter(&mut self, column: &Fragment, need: Need) {
		self.guards.push(Guard {
			column: column.clone(),
			need,
		});
	}

	pub(crate) fn leave(&mut self) {
		self.guards.pop();
	}

	pub(crate) fn finish(self, result: Expression) -> Stepped {
		Stepped {
			steps: self.made,
			result,
		}
	}
}
