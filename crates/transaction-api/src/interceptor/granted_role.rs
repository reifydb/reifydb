// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::identity::GrantedRole;
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct GrantedRolePostCreateContext<'a> {
	pub post: &'a GrantedRole,
}

impl<'a> GrantedRolePostCreateContext<'a> {
	pub fn new(post: &'a GrantedRole) -> Self {
		Self {
			post,
		}
	}
}

pub trait GrantedRolePostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn GrantedRolePostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: GrantedRolePostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureGrantedRolePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureGrantedRolePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureGrantedRolePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> GrantedRolePostCreateInterceptor for ClosureGrantedRolePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn granted_role_post_create<F>(f: F) -> ClosureGrantedRolePostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureGrantedRolePostCreateInterceptor::new(f)
}

pub struct GrantedRolePreDeleteContext<'a> {
	pub pre: &'a GrantedRole,
}

impl<'a> GrantedRolePreDeleteContext<'a> {
	pub fn new(pre: &'a GrantedRole) -> Self {
		Self {
			pre,
		}
	}
}

pub trait GrantedRolePreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn GrantedRolePreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: GrantedRolePreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureGrantedRolePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureGrantedRolePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureGrantedRolePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> GrantedRolePreDeleteInterceptor for ClosureGrantedRolePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn granted_role_pre_delete<F>(f: F) -> ClosureGrantedRolePreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut GrantedRolePreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureGrantedRolePreDeleteInterceptor::new(f)
}
