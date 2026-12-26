// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{id::buffer::RingBufferId, ringbuffer::RingBuffer};
use reifydb_value::error::ValueError;

use crate::interceptor::chain::InterceptorChain;

pub struct RingBufferPostCreateContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: RingBufferId,
	pub post: &'a RingBuffer,
}

impl<'a> RingBufferPostCreateContext<'a> {
	pub fn new(namespace: &'a str, post: &'a RingBuffer) -> Self {
		Self {
			namespace,
			name: &post.name,
			id: post.id,
			post,
		}
	}
}

pub trait RingBufferPostCreateInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn RingBufferPostCreateInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: RingBufferPostCreateContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureRingBufferPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferPostCreateInterceptor for ClosureRingBufferPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn ringbuffer_post_create<F>(f: F) -> ClosureRingBufferPostCreateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPostCreateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureRingBufferPostCreateInterceptor::new(f)
}

pub struct RingBufferPreDeleteContext<'a> {
	pub namespace: &'a str,
	pub name: &'a str,
	pub id: RingBufferId,
	pub pre: &'a RingBuffer,
}

impl<'a> RingBufferPreDeleteContext<'a> {
	pub fn new(namespace: &'a str, pre: &'a RingBuffer) -> Self {
		Self {
			namespace,
			name: &pre.name,
			id: pre.id,
			pre,
		}
	}
}

pub trait RingBufferPreDeleteInterceptor: Send + Sync {
	fn intercept<'a>(&self, ctx: &mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError>;
}

impl InterceptorChain<dyn RingBufferPreDeleteInterceptor + Send + Sync> {
	pub fn execute(&self, mut ctx: RingBufferPreDeleteContext) -> Result<(), ValueError> {
		for interceptor in &self.interceptors {
			interceptor.intercept(&mut ctx)?;
		}
		Ok(())
	}
}

pub struct ClosureRingBufferPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferPreDeleteInterceptor for ClosureRingBufferPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub fn ringbuffer_pre_delete<F>(f: F) -> ClosureRingBufferPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
{
	ClosureRingBufferPreDeleteInterceptor::new(f)
}
