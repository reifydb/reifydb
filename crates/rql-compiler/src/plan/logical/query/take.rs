// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::nodes::TakeLimit;
use reifydb_rql_syntax::{
	ast::ast::{
		Ast,
		query::{AstTake, AstTakeValue},
	},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, LogicalPlan, TakeNode};

impl Compiler {
	pub(crate) fn compile_take(&self, ast: AstTake) -> Result<LogicalPlan, ValueError> {
		let take = match ast.take {
			AstTakeValue::Literal(n) => TakeLimit::Literal(n),
			AstTakeValue::Variable(tok) => {
				let name = tok.text().trim_start_matches('$').to_string();
				TakeLimit::Variable(name)
			}
		};
		Ok(LogicalPlan::Take(TakeNode {
			take,
		}))
	}
}

impl TakeNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Take(AstTake {
			token: Fragment::internal("take"),
			take: match &self.take {
				TakeLimit::Literal(count) => AstTakeValue::Literal(*count),
				TakeLimit::Variable(name) => {
					AstTakeValue::Variable(Fragment::internal(format!("${name}")))
				}
			},
		}))
	}
}
