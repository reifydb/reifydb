// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::authentication::Authentication;
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct AuthenticationPostCreateContext<'a> {
	pub post: &'a Authentication,
}

impl<'a> AuthenticationPostCreateContext<'a> {
	pub fn new(post: &'a Authentication) -> Self {
		Self {
			post,
		}
	}
}

pub trait AuthenticationPostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn AuthenticationPostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: AuthenticationPostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureAuthenticationPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureAuthenticationPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureAuthenticationPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> AuthenticationPostCreateInterceptor for ClosureAuthenticationPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn authentication_post_create<F>(f: F) -> ClosureAuthenticationPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPostCreateContext<'a>) -> Result<(), ValueError>
		+ Send
		+ Sync
		+ Clone
		+ 'static,
{
	ClosureAuthenticationPostCreateInterceptor::new(f)
}

pub struct AuthenticationPreDeleteContext<'a> {
	pub pre: &'a Authentication,
}

impl<'a> AuthenticationPreDeleteContext<'a> {
	pub fn new(pre: &'a Authentication) -> Self {
		Self {
			pre,
		}
	}
}

pub trait AuthenticationPreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn AuthenticationPreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: AuthenticationPreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureAuthenticationPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureAuthenticationPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureAuthenticationPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> AuthenticationPreDeleteInterceptor for ClosureAuthenticationPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn authentication_pre_delete<F>(f: F) -> ClosureAuthenticationPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut AuthenticationPreDeleteContext<'a>) -> Result<(), ValueError>
		+ Send
		+ Sync
		+ Clone
		+ 'static,
{
	ClosureAuthenticationPreDeleteInterceptor::new(f)
}
