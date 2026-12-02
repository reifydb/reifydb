// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction::interceptor::{builder::InterceptorBuilder, filter::InterceptFilter};

mod object;
mod row;

pub trait WithInterceptorBuilder: Sized {
	fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder;

	fn intercept(self) -> InterceptBuilder<Self> {
		InterceptBuilder::new(self)
	}
}

pub struct InterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
}

impl<B: WithInterceptorBuilder> InterceptBuilder<B> {
	pub fn new(builder: B) -> Self {
		Self {
			builder,
		}
	}

	pub fn table_row(self, spec: &str) -> TableRowInterceptBuilder<B> {
		TableRowInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn table(self, spec: &str) -> TableInterceptBuilder<B> {
		TableInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn ringbuffer_row(self, spec: &str) -> RingBufferRowInterceptBuilder<B> {
		RingBufferRowInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn ringbuffer(self, spec: &str) -> RingBufferInterceptBuilder<B> {
		RingBufferInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn view(self, spec: &str) -> ViewInterceptBuilder<B> {
		ViewInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn namespace(self, spec: &str) -> NamespaceInterceptBuilder<B> {
		NamespaceInterceptBuilder::new(self.builder, InterceptFilter::parse(spec))
	}

	pub fn done(self) -> B {
		self.builder
	}
}

pub struct TableRowInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}

pub struct RingBufferRowInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}

pub struct TableInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}

pub struct ViewInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}

pub struct RingBufferInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}

pub struct NamespaceInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: InterceptFilter,
}
