// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::interceptor::ringbuffer_row::{
	RingBufferRowPostDeleteContext, RingBufferRowPostDeleteInterceptor, RingBufferRowPostInsertContext,
	RingBufferRowPostInsertInterceptor, RingBufferRowPostUpdateContext, RingBufferRowPostUpdateInterceptor,
	RingBufferRowPreDeleteContext, RingBufferRowPreDeleteInterceptor, RingBufferRowPreInsertContext,
	RingBufferRowPreInsertInterceptor, RingBufferRowPreUpdateContext, RingBufferRowPreUpdateInterceptor,
};

pub struct ClosureRingBufferRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPreInsertInterceptor for ClosureRingBufferRowPreInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPreInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureRingBufferRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPostInsertInterceptor for ClosureRingBufferRowPostInsertInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostInsertContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPostInsertContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureRingBufferRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPreUpdateInterceptor for ClosureRingBufferRowPreUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPreUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureRingBufferRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPostUpdateInterceptor for ClosureRingBufferRowPostUpdateInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostUpdateContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPostUpdateContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureRingBufferRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPreDeleteInterceptor for ClosureRingBufferRowPreDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPreDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPreDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}

pub struct ClosureRingBufferRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	closure: F,
}

impl<F> ClosureRingBufferRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	pub fn new(closure: F) -> Self {
		Self {
			closure,
		}
	}
}

impl<F> Clone for ClosureRingBufferRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
{
	fn clone(&self) -> Self {
		Self {
			closure: self.closure.clone(),
		}
	}
}

impl<F> RingBufferRowPostDeleteInterceptor for ClosureRingBufferRowPostDeleteInterceptor<F>
where
	F: for<'a> Fn(&mut RingBufferRowPostDeleteContext<'a>) -> Result<(), ValueError> + Send + Sync,
{
	fn intercept<'a>(&self, ctx: &mut RingBufferRowPostDeleteContext<'a>) -> Result<(), ValueError> {
		(self.closure)(ctx)
	}
}
