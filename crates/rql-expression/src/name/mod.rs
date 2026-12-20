// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::print::printer::print_label;
use reifydb_value::fragment::Fragment;

use crate::{Expression, identifier::ColumnIdentifier, syntax::to_label_syntax};

pub fn display_label(expr: &Expression) -> Fragment {
	match expr {
		Expression::Alias(alias) => alias.alias.0.clone(),
		Expression::Column(column) => column.0.name.clone(),
		_ => {
			let label = to_label_syntax(expr)
				.and_then(|tree| print_label(&tree))
				.unwrap_or_else(|error| panic!("no label for {expr:?}: {error:?}"));
			Fragment::internal(label)
		}
	}
}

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
