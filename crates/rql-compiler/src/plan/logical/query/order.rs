// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::sort::{SortDirection, SortKey};
use reifydb_rql_syntax::{
	ast::{
		ast::{Ast, query::AstSort},
		identifier::MaybeQualifiedColumnIdentifier,
	},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, LogicalPlan, OrderNode};

impl Compiler {
	pub(crate) fn compile_sort(&self, ast: AstSort) -> Result<LogicalPlan, ValueError> {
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
		}))
	}
}

impl OrderNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Sort(AstSort {
			token: Fragment::internal("sort"),
			columns: self
				.by
				.iter()
				.map(|key| {
					MaybeQualifiedColumnIdentifier::unqualified(Fragment::internal(
						key.column.text(),
					))
				})
				.collect(),
			directions: self
				.by
				.iter()
				.map(|key| {
					Some(Fragment::internal(match key.direction {
						SortDirection::Asc => "asc",
						SortDirection::Desc => "desc",
					}))
				})
				.collect(),
		}))
	}
}
