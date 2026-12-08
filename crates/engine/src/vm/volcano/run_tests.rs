// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use reifydb_codec::row::view::Row;
use reifydb_rql::nodes::RunTestsNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	run_tests::run::run_tests,
	vm::{
		vm::{EMPTY_PARAMS, Vm},
		volcano::{
			border::split_batch,
			layout::RowLayout,
			query::{QueryContext, QueryNode},
		},
	},
};

pub(crate) struct RunTestsQueryNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl RunTestsQueryNode {
	#[instrument(level = "trace", skip_all, name = "volcano::run_tests::compile")]
	pub fn new(node: RunTestsNode, context: &QueryContext, rx: &mut Transaction<'_>) -> Result<Self, ValueError> {
		let mut vm =
			Vm::from_services(context.symbols.clone(), &context.services, &EMPTY_PARAMS, context.identity);
		let (layout, rows) = split_batch(&run_tests(&mut vm, &context.services, rx, node)?)?;
		Ok(Self {
			layout,
			rows: rows.into_iter(),
		})
	}
}

impl QueryNode for RunTestsQueryNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::run_tests::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.next())
	}
}
