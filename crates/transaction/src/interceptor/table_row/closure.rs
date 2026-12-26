// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::interceptor::table_row::{
	TableRowPostDeleteContext, TableRowPostDeleteInterceptor, TableRowPostInsertContext,
	TableRowPostInsertInterceptor, TableRowPostUpdateContext, TableRowPostUpdateInterceptor,
	TableRowPreDeleteContext, TableRowPreDeleteInterceptor, TableRowPreInsertContext, TableRowPreInsertInterceptor,
	TableRowPreUpdateContext, TableRowPreUpdateInterceptor,
};

pub struct ClosureTableRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPreInsertInterceptor for ClosureTableRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPreInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureTableRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPostInsertInterceptor for ClosureTableRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPostInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureTableRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPreUpdateInterceptor for ClosureTableRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPreUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureTableRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPostUpdateInterceptor for ClosureTableRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPostUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureTableRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPreDeleteInterceptor for ClosureTableRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureTableRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTableRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTableRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TableRowPostDeleteInterceptor for ClosureTableRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TableRowPostDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}
