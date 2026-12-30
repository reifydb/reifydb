// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	error::diagnostic::catalog::namespace_not_found,
	interface::catalog::procedure::{ProcedureParam, RqlTrigger},
};
use reifydb_rql_expression_compile::convert::convert_procedure_param_type;
use reifydb_rql_plan::{logical, nodes, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_procedure(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::CreateProcedureNode,
	) -> Result<PhysicalPlan, ValueError> {
		if create.on_event.is_some() {
			return self.compile_create_handler(rx, create);
		}

		let ns_segments: Vec<&str> = create.procedure.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.procedure.namespace.first() {
				let interned = n.to_owned();
				interned.with_text(ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_segments.join("::")));
		};

		let mut params = Vec::with_capacity(create.params.len());
		for param in &create.params {
			let constraint = convert_procedure_param_type(&param.param_type)?;
			params.push(ProcedureParam {
				name: param.name.text().to_string(),
				param_type: constraint,
			});
		}

		Ok(PhysicalPlan::CreateProcedure(nodes::create::CreateProcedureNode {
			namespace,
			name: create.procedure.name.to_owned(),
			params,
			body_source: create.body_source,
			trigger: RqlTrigger::Call,
			is_test: create.is_test,
			run_as: create.run_as,
		}))
	}
}
