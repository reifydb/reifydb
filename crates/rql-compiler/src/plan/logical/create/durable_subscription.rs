// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::kind::CatalogObjectKind;
use reifydb_model::interface::catalog::{queue::QueueDispatch, view::QueueView};
use reifydb_rql_syntax::ast::ast::create_view::AstCreateDurableSubscription;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::{
	Compiler, LogicalPlan,
	create::{
		catalog_partition_by, check_partition_columns,
		deferred::{
			change_column, queue_view_columns, reject_reserved_queue_view_columns, source_rownum_column,
		},
		node::CreateDurableSubscriptionNode,
		queue::{compile_dispatch, compile_done, compile_retry},
		reject_value_mode_on_queue,
	},
};

impl Compiler {
	pub(crate) fn compile_durable_subscription(
		&self,
		ast: AstCreateDurableSubscription,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let ns_segments: Vec<&str> = ast.subscription.namespace.iter().map(|n| n.text()).collect();
		let mut columns = self.compile_view_columns(
			ast.columns,
			&ns_segments,
			CatalogObjectKind::DurableSubscription,
			tx,
		)?;

		reject_reserved_queue_view_columns(
			CatalogObjectKind::DurableSubscription,
			ast.subscription.name.text(),
			&columns,
		)?;
		reject_value_mode_on_queue(&ast.queue.partition_by)?;
		check_partition_columns(&columns, &ast.queue.partition_by, &ns_segments)?;

		columns.push(change_column());
		columns.push(source_rownum_column());

		let dispatch = match &ast.queue.dispatch {
			Some(dispatch) => compile_dispatch(dispatch, &queue_view_columns(&columns), &ns_segments)?,
			None => QueueDispatch::Fifo {
				ordered_by: Some(QueueView::SOURCE_ROWNUM_COLUMN.to_string()),
			},
		};
		let done = compile_done(ast.queue.done.as_ref())?;
		let retry = compile_retry(ast.queue.retry.as_ref())?;

		let as_clause = self.compile_flow_body(ast.as_clause, tx)?;

		Ok(LogicalPlan::CreateDurableSubscription(CreateDurableSubscriptionNode {
			subscription: ast.subscription,
			columns,
			as_clause,
			partition_by: catalog_partition_by(&ast.queue.partition_by),
			dispatch,
			done,
			retry,
		}))
	}
}
