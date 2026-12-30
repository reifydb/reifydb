// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{AlterSequenceNode, LogicalPlan};
use reifydb_rql_syntax::ast::{
	ast::{Ast, alter::AstAlterSequence},
	identifier::{MaybeQualifiedColumnIdentifier, MaybeQualifiedColumnObject},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, resolver};

impl Compiler {
	pub(crate) fn compile_alter_sequence(&self, ast: AstAlterSequence) -> Result<LogicalPlan, ValueError> {
		let namespace = if ast.sequence.namespace.is_empty() {
			vec![Fragment::internal(resolver::NAMESPACE_DEFAULT)]
		} else {
			ast.sequence.namespace.clone()
		};
		let sequence_name = ast.sequence.name.clone();

		let column = MaybeQualifiedColumnIdentifier {
			object: MaybeQualifiedColumnObject::Qualified {
				namespace,
				name: sequence_name,
			},
			name: ast.column,
		};

		Ok(LogicalPlan::AlterSequence(AlterSequenceNode {
			sequence: ast.sequence,
			column,
			value: ExpressionCompiler::compile(Ast::Literal(ast.value))?,
		}))
	}
}
