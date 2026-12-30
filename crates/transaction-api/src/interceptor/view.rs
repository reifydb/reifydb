// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::object::ViewId, view::View};
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct ViewPostCreateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: ViewId,
	pub post: &'a View,
}

impl<'a> ViewPostCreateContext<'a> {
	pub fn new(namespace: &'a str, post: &'a View) -> Self {
		Self {
			namespace,
			name: post.name(),
			id: post.id(),
			post,
		}
	}
}

pub trait ViewPostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut ViewPostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn ViewPostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: ViewPostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureViewPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureViewPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureViewPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> ViewPostCreateInterceptor for ClosureViewPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut ViewPostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn view_post_create<F>(f: F) -> ClosureViewPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureViewPostCreateInterceptor::new(f)
}

pub struct ViewPreDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: ViewId,
	pub pre: &'a View,
}

impl<'a> ViewPreDeleteContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a View) -> Self {
		Self {
			namespace,
			name: pre.name(),
			id: pre.id(),
			pre,
		}
	}
}

pub trait ViewPreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut ViewPreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn ViewPreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: ViewPreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureViewPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureViewPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureViewPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> ViewPreDeleteInterceptor for ClosureViewPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn view_pre_delete<F>(f: F) -> ClosureViewPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut ViewPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureViewPreDeleteInterceptor::new(f)
}
