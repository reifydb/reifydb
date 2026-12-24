// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct DictionaryPostCreateContext<'a> {
	pub post: &'a Dictionary,
}

impl<'a> DictionaryPostCreateContext<'a> {
	pub fn new(post: &'a Dictionary) -> Self {
		Self {
			post,
		}
	}
}

pub trait DictionaryPostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryPostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryPostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureDictionaryPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryPostCreateInterceptor for ClosureDictionaryPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_post_create<F>(f: F) -> ClosureDictionaryPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureDictionaryPostCreateInterceptor::new(f)
}

pub struct DictionaryPreUpdateContext<'a> {
	pub pre: &'a Dictionary,
}

impl<'a> DictionaryPreUpdateContext<'a> {
	pub fn new(pre: &'a Dictionary) -> Self {
		Self {
			pre,
		}
	}
}

pub trait DictionaryPreUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryPreUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryPreUpdateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureDictionaryPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryPreUpdateInterceptor for ClosureDictionaryPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_pre_update<F>(f: F) -> ClosureDictionaryPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureDictionaryPreUpdateInterceptor::new(f)
}

pub struct DictionaryPostUpdateContext<'a> {
	pub pre: &'a Dictionary,
	pub post: &'a Dictionary,
}

impl<'a> DictionaryPostUpdateContext<'a> {
	pub fn new(pre: &'a Dictionary, post: &'a Dictionary) -> Self {
		Self {
			pre,
			post,
		}
	}
}

pub trait DictionaryPostUpdateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryPostUpdateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryPostUpdateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureDictionaryPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryPostUpdateInterceptor for ClosureDictionaryPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_post_update<F>(f: F) -> ClosureDictionaryPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureDictionaryPostUpdateInterceptor::new(f)
}

pub struct DictionaryPreDeleteContext<'a> {
	pub pre: &'a Dictionary,
}

impl<'a> DictionaryPreDeleteContext<'a> {
	pub fn new(pre: &'a Dictionary) -> Self {
		Self {
			pre,
		}
	}
}

pub trait DictionaryPreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryPreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryPreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureDictionaryPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryPreDeleteInterceptor for ClosureDictionaryPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_pre_delete<F>(f: F) -> ClosureDictionaryPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureDictionaryPreDeleteInterceptor::new(f)
}
