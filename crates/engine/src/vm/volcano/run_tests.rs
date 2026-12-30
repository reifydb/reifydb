// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, vec::IntoIter};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::internal_error;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::RunTestsNode;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	run_tests::run::run_tests,
	vm::{
		vm::{EMPTY_PARAMS, Vm},
		volcano::query::{Next, QueryContext, QueryNode},
	},
};

pub(crate) struct RunTestsQueryNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl RunTestsQueryNode {
	#[instrument(level = "trace", skip_all, name = "volcano::run_tests::compile")]
	pub fn new(node: RunTestsNode, context: &QueryContext, rx: &mut Transaction<'_>) -> Result<Self, ValueError> {
		let mut vm = Vm::from_services(
			context.symbols.clone(),
			&context.services,
			EMPTY_PARAMS.clone(),
			context.identity,
		);
		let Variable::Rows {
			layout,
			rows,
		} = run_tests(&mut vm, &context.services, rx, node)?
		else {
			return Err(internal_error!("RUN TESTS answered a variable that is not rows"));
		};
		Ok(Self {
			layout: Arc::unwrap_or_clone(layout),
			rows: Arc::unwrap_or_clone(rows).into_iter(),
		})
	}
}

impl QueryNode for RunTestsQueryNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::run_tests::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("RunTestsQueryNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
