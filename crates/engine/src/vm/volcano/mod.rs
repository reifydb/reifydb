// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use layout::NO_COLUMNS;
use query::{QueryContext, QueryNode};
use reifydb_codec::row::layout::RowLayout;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::query::Next;

pub(crate) struct NoopNode;

impl QueryNode for NoopNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _: &mut Transaction<'a>, _: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(Next::Done)
	}

	fn describe(&self) -> (&'static str, String) {
		("NoopNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

pub mod aggregate;
pub mod apply;
pub mod assert;
pub(crate) mod branch_count;
pub mod changes;
pub mod compile;
pub(crate) mod copied_bytes;
pub mod distinct;
pub mod environment;
pub mod extend;
pub mod filter;
pub mod generator;
pub mod inline;
pub mod join;
pub mod layout;
pub mod lookup;
pub mod map;
pub(crate) mod partition_parameter;
pub mod patch;
pub mod query;
pub mod returning;
pub mod row_lookup;
pub(crate) mod rows;
pub mod run_tests;
pub mod scan;
pub(crate) mod series_parameter;
pub mod sort;
pub mod take;
pub mod top_k;
pub(crate) mod udf;
pub(crate) mod udf_inline;
pub(crate) mod udf_splice;
pub mod union;
pub mod variable;
pub mod window;
