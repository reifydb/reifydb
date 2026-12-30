// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, table::EncodedTableRowBuilder};
use reifydb_model::interface::catalog::table::Table;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::interceptor::{
	WithInterceptors,
	table_row::{
		TableRowInterceptor, TableRowPostDeleteContext, TableRowPostInsertContext, TableRowPostUpdateContext,
		TableRowPreDeleteContext, TableRowPreInsertContext, TableRowPreUpdateContext,
	},
};

impl TableRowInterceptor {
	pub fn pre_insert(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		rows: &mut [EncodedTableRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = TableRowPreInsertContext::new(namespace, table, ids, rows);
		txn.table_row_pre_insert_interceptors().execute(ctx)
	}

	pub fn post_insert(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		bytes_slice: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = TableRowPostInsertContext::new(namespace, table, ids, bytes_slice);
		txn.table_row_post_insert_interceptors().execute(ctx)
	}

	pub fn pre_update(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		rows: &mut [EncodedTableRowBuilder],
	) -> Result<(), ValueError> {
		let ctx = TableRowPreUpdateContext::new(namespace, table, ids, rows);
		txn.table_row_pre_update_interceptors().execute(ctx)
	}

	pub fn post_update(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		posts: &[EncodedBytes],
		pres: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = TableRowPostUpdateContext::new(namespace, table, ids, posts, pres);
		txn.table_row_post_update_interceptors().execute(ctx)
	}

	pub fn pre_delete(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
	) -> Result<(), ValueError> {
		let ctx = TableRowPreDeleteContext::new(namespace, table, ids);
		txn.table_row_pre_delete_interceptors().execute(ctx)
	}

	pub fn post_delete(
		txn: &mut impl WithInterceptors,
		namespace: &str,
		table: &Table,
		ids: &[RowNumber],
		deleted: &[EncodedBytes],
	) -> Result<(), ValueError> {
		let ctx = TableRowPostDeleteContext::new(namespace, table, ids, deleted);
		txn.table_row_post_delete_interceptors().execute(ctx)
	}
}
