// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::internal_error;
use reifydb_rql_evaluate::expression::udf_extract::{Guard, Need};
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};

pub(crate) struct BoundGuard {
	index: usize,
	need: Need,
}

pub(crate) fn bind_guards(guards: &[Guard], columns: &[(String, FieldType)]) -> Result<Vec<BoundGuard>, ValueError> {
	guards.iter()
		.map(|guard| {
			let name = guard.column.text();
			let index = columns.iter().rposition(|(column, _)| column == name).ok_or_else(|| {
				internal_error!("the condition {} is not computed before its call", name)
			})?;
			Ok(BoundGuard {
				index,
				need: guard.need,
			})
		})
		.collect()
}

pub(crate) fn are_met(guards: &[BoundGuard], values: &[Value]) -> bool {
	guards.iter().all(|guard| guard.need.is_met(&values[guard.index]))
}
