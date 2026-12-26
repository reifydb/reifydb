// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::TableId, table::Table};
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct TablePostCreateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub post: &'a Table,
}

impl<'a> TablePostCreateContext<'a> {
	pub fn new(namespace: &'a str, post: &'a Table) -> Self {
		Self {
			namespace,
			name: &post.name,
			id: post.id,
			post,
		}
	}
}

pub trait TablePostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TablePostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TablePostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TablePostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureTablePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTablePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTablePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TablePostCreateInterceptor for ClosureTablePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TablePostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn table_post_create<F>(f: F) -> ClosureTablePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTablePostCreateInterceptor::new(f)
}

pub struct TablePreUpdateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub pre: &'a Table,
}

impl<'a> TablePreUpdateContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a Table) -> Self {
		Self {
			namespace,
			name: &pre.name,
			id: pre.id,
			pre,
		}
	}
}

pub trait TablePreUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TablePreUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TablePreUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TablePreUpdateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureTablePreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTablePreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTablePreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TablePreUpdateInterceptor for ClosureTablePreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TablePreUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn table_pre_update<F>(f: F) -> ClosureTablePreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTablePreUpdateInterceptor::new(f)
}

pub struct TablePostUpdateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub pre: &'a Table,
	pub post: &'a Table,
}

impl<'a> TablePostUpdateContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a Table, post: &'a Table) -> Self {
		Self {
			namespace,
			name: &post.name,
			id: post.id,
			pre,
			post,
		}
	}
}

pub trait TablePostUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TablePostUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TablePostUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TablePostUpdateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureTablePostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTablePostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTablePostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TablePostUpdateInterceptor for ClosureTablePostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TablePostUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn table_post_update<F>(f: F) -> ClosureTablePostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut TablePostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTablePostUpdateInterceptor::new(f)
}

pub struct TablePreDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: TableId,
	pub pre: &'a Table,
}

impl<'a> TablePreDeleteContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a Table) -> Self {
		Self {
			namespace,
			name: &pre.name,
			id: pre.id,
			pre,
		}
	}
}

pub trait TablePreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut TablePreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn TablePreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: TablePreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureTablePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureTablePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureTablePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> TablePreDeleteInterceptor for ClosureTablePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut TablePreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn table_pre_delete<F>(f: F) -> ClosureTablePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut TablePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureTablePreDeleteInterceptor::new(f)
}
