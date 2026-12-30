// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, table::EncodedTableRowBuilder};
use reifydb_model::interface::catalog::{id::object::TableId, table::Table};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::interceptor::{
	chain::InterceptorChain,
	table_row::closure::{
		ClosureTableRowPostDeleteInterceptor, ClosureTableRowPostInsertInterceptor,
		ClosureTableRowPostUpdateInterceptor, ClosureTableRowPreDeleteInterceptor,
		ClosureTableRowPreInsertInterceptor, ClosureTableRowPreUpdateInterceptor,
	},
};

pub mod closure;
pub(crate) mod dispatch;

pub struct TableRowPreInsertContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
	pub rows: &'a mut [EncodedTableRowBuilder],
}

impl<'a> TableRowPreInsertContext<'a> {
	pub fn new(
		namespace: &'a str,
		table: &'a Table,
		ids: &'a [RowNumber],
		rows: &'a mut [EncodedTableRowBuilder],
	) -> Self {
		assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
			rows,
		}
	}
}

pub trait TableRowPreInsertInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPreInsertContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPreInsertInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPreInsertContext) -> Result<(), ValueError> {
		let original_len = ctx.rows.len();
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
			assert_eq!(ctx.rows.len(), original_len, "pre_insert interceptor changed row count");
		}
		Ok(())
	}
}

pub fn table_row_pre_insert<F>(f: F) -> ClosureTableRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPreInsertInterceptor::new(f)
}

pub struct TableRowPostInsertContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
	pub rows: &'a [EncodedBytes],
}

impl<'a> TableRowPostInsertContext<'a> {
	pub fn new(namespace: &'a str, table: &'a Table, ids: &'a [RowNumber], rows: &'a [EncodedBytes]) -> Self {
		assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
			rows,
		}
	}
}

pub trait TableRowPostInsertInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPostInsertContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPostInsertInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPostInsertContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub fn table_row_post_insert<F>(f: F) -> ClosureTableRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPostInsertInterceptor::new(f)
}

pub struct TableRowPreUpdateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
	pub rows: &'a mut [EncodedTableRowBuilder],
}

impl<'a> TableRowPreUpdateContext<'a> {
	pub fn new(
		namespace: &'a str,
		table: &'a Table,
		ids: &'a [RowNumber],
		rows: &'a mut [EncodedTableRowBuilder],
	) -> Self {
		assert_eq!(ids.len(), rows.len(), "ids/rows length mismatch");
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
			rows,
		}
	}
}

pub trait TableRowPreUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPreUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPreUpdateContext) -> Result<(), ValueError> {
		let original_len = ctx.rows.len();
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
			assert_eq!(ctx.rows.len(), original_len, "pre_update interceptor changed row count");
		}
		Ok(())
	}
}

pub fn table_row_pre_update<F>(f: F) -> ClosureTableRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPreUpdateInterceptor::new(f)
}

pub struct TableRowPostUpdateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
	pub posts: &'a [EncodedBytes],
	pub pres: &'a [EncodedBytes],
}

impl<'a> TableRowPostUpdateContext<'a> {
	pub fn new(
		namespace: &'a str,
		table: &'a Table,
		ids: &'a [RowNumber],
		posts: &'a [EncodedBytes],
		pres: &'a [EncodedBytes],
	) -> Self {
		assert_eq!(ids.len(), posts.len(), "ids/posts length mismatch");
		assert_eq!(ids.len(), pres.len(), "ids/pres length mismatch");
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
			posts,
			pres,
		}
	}
}

pub trait TableRowPostUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPostUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPostUpdateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub fn table_row_post_update<F>(f: F) -> ClosureTableRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPostUpdateInterceptor::new(f)
}

pub struct TableRowPreDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
}

impl<'a> TableRowPreDeleteContext<'a> {
	pub fn new(namespace: &'a str, table: &'a Table, ids: &'a [RowNumber]) -> Self {
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
		}
	}
}

pub trait TableRowPreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub fn table_row_pre_delete<F>(f: F) -> ClosureTableRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPreDeleteInterceptor::new(f)
}

pub struct TableRowPostDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub table: &'a Table,
	pub ids: &'a [RowNumber],
	pub deleted_rows: &'a [EncodedBytes],
}

impl<'a> TableRowPostDeleteContext<'a> {
	pub fn new(
		namespace: &'a str,
		table: &'a Table,
		ids: &'a [RowNumber],
		deleted_rows: &'a [EncodedBytes],
	) -> Self {
		assert_eq!(ids.len(), deleted_rows.len(), "ids/deleted_rows length mismatch");
		Self {
			namespace,
			name: &table.name,
			id: table.id,
			table,
			ids,
			deleted_rows,
		}
	}
}

pub trait TableRowPostDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TableRowPostDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TableRowPostDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub fn table_row_post_delete<F>(f: F) -> ClosureTableRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTableRowPostDeleteInterceptor::new(f)
}

pub struct TableRowInterceptor;
