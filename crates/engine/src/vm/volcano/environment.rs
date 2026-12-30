// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	environment::create_env_rows,
	vm::volcano::query::{Next, QueryContext, QueryNode},
};

pub(crate) struct EnvironmentNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl EnvironmentNode {
	#[instrument(level = "trace", skip_all, name = "volcano::environment::compile")]
	pub fn new() -> Result<Self, ValueError> {
		let (layout, rows) = create_env_rows()?;
		Ok(Self {
			layout,
			rows: rows.into_iter(),
		})
	}
}

impl QueryNode for EnvironmentNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::environment::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.next().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("EnvironmentNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
