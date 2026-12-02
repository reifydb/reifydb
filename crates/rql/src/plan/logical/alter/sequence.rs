// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::{
		ast::{Ast, alter::AstAlterSequence},
		identifier::{MaybeQualifiedColumnIdentifier, MaybeQualifiedColumnObject},
	},
	bump::BumpFragment,
};
use reifydb_value::error::ValueError;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{AlterSequenceNode, Compiler, LogicalPlan, resolver},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_alter_sequence(
		&self,
		ast: AstAlterSequence<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let namespace = if ast.sequence.namespace.is_empty() {
			vec![BumpFragment::internal(self.bump, resolver::DEFAULT_NAMESPACE)]
		} else {
			ast.sequence.namespace.clone()
		};
		let sequence_name = ast.sequence.name;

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
