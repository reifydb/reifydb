// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::sort::{SortDirection, SortKey};
use reifydb_rql_frontend::ast::ast::query::AstSort;
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, LogicalPlan, OrderNode};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_sort(&self, ast: AstSort<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::Order(OrderNode {
			by: ast.columns
				.into_iter()
				.zip(ast.directions)
				.map(|(column, direction)| {
					let direction = direction
						.map(|direction| match direction.text().to_lowercase().as_str() {
							"asc" => SortDirection::Asc,
							_ => SortDirection::Desc,
						})
						.unwrap_or(SortDirection::Desc);

					SortKey {
						column: column.name.to_owned(),
						direction,
					}
				})
				.collect(),
			rql: ast.rql.to_string(),
		}))
	}
}
