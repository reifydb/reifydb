// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId},
};

use crate::interceptor::chain::InterceptorChain;

pub(crate) mod dispatch;

pub struct DictionaryRowPreInsertContext<'a> {
	pub dictionary: &'a Dictionary,
	pub values: &'a mut [Value],
}

impl<'a> DictionaryRowPreInsertContext<'a> {
	pub fn new(dictionary: &'a Dictionary, values: &'a mut [Value]) -> Self {
		Self {
			dictionary,
			values,
		}
	}
}

pub trait DictionaryRowPreInsertInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryRowPreInsertInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryRowPreInsertContext) -> Result<(), ValueError> {
		let original_len = ctx.values.len();
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
			assert_eq!(ctx.values.len(), original_len, "pre_insert interceptor changed values count");
		}
		Ok(())
	}
}

pub struct ClosureDictionaryRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryRowPreInsertInterceptor for ClosureDictionaryRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_row_pre_insert<F>(f: F) -> ClosureDictionaryRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureDictionaryRowPreInsertInterceptor::new(f)
}

pub struct DictionaryRowPostInsertContext<'a> {
	pub dictionary: &'a Dictionary,
	pub ids: &'a [DictionaryEntryId],
	pub values: &'a [Value],
}

impl<'a> DictionaryRowPostInsertContext<'a> {
	pub fn new(dictionary: &'a Dictionary, ids: &'a [DictionaryEntryId], values: &'a [Value]) -> Self {
		assert_eq!(ids.len(), values.len(), "ids/values length mismatch");
		Self {
			dictionary,
			ids,
			values,
		}
	}
}

pub trait DictionaryRowPostInsertInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn DictionaryRowPostInsertInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: DictionaryRowPostInsertContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureDictionaryRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureDictionaryRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureDictionaryRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> DictionaryRowPostInsertInterceptor for ClosureDictionaryRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn dictionary_row_post_insert<F>(f: F) -> ClosureDictionaryRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut DictionaryRowPostInsertContext<'a>) -> Result<(), ValueError>
		+ Send
		+ Sync
		+ Clone
		+ 'static,
{
	ClosureDictionaryRowPostInsertInterceptor::new(f)
}

pub struct DictionaryRowInterceptor;
