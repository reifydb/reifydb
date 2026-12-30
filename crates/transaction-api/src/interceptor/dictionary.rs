// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::interceptor::chain::InterceptorChain;

pub struct DictionaryPostCreateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: DictionaryId,
	pub post: &'a Dictionary,
}

impl<'a> DictionaryPostCreateContext<'a> {
	pub fn new(namespace: &'a str, post: &'a Dictionary) -> Self {
		Self {
			namespace,
			name: &post.name,
			id: post.id,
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

pub struct DictionaryPreDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: DictionaryId,
	pub pre: &'a Dictionary,
}

impl<'a> DictionaryPreDeleteContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a Dictionary) -> Self {
		Self {
			namespace,
			name: &pre.name,
			id: pre.id,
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
