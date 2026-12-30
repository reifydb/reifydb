// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{Expression, identifier::ColumnIdentifier};

pub fn column_refs(expr: &Expression) -> Vec<&ColumnIdentifier> {
	let mut refs = Vec::new();
	expr.visit(|e| match e {
		Expression::Column(col) => refs.push(&col.0),
		Expression::AccessSource(access) => refs.push(&access.column),
		_ => {}
	});
	refs
}

#[cfg(test)]
mod tests;
