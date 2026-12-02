// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::ast::ast::create_object::AstCreateDictionary;
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, LogicalPlan, create::node::CreateDictionaryNode};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_dictionary(
		&self,
		ast: AstCreateDictionary<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateDictionary(CreateDictionaryNode {
			dictionary: ast.dictionary,
			if_not_exists: ast.if_not_exists,
			value_type: ast.value_type,
			id_type: ast.id_type,
		}))
	}
}
