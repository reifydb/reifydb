// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::interceptor::{
	builder::InterceptorBuilder,
	filter::{NamespaceFilter, ObjectFilter},
	target::{HookKind, HookTarget},
};
use reifydb_value::error::ValueError;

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

	pub fn table_row(mut self, spec: &str) -> TableRowInterceptBuilder<B> {
		let filter = accept(ObjectFilter::parse(spec), HookKind::TableRow, spec, &mut self.builder);
		TableRowInterceptBuilder::new(self.builder, filter)
	}

	pub fn table(mut self, spec: &str) -> TableInterceptBuilder<B> {
		let filter = accept(ObjectFilter::parse(spec), HookKind::Table, spec, &mut self.builder);
		TableInterceptBuilder::new(self.builder, filter)
	}

	pub fn ringbuffer_row(mut self, spec: &str) -> RingBufferRowInterceptBuilder<B> {
		let filter = accept(ObjectFilter::parse(spec), HookKind::RingBufferRow, spec, &mut self.builder);
		RingBufferRowInterceptBuilder::new(self.builder, filter)
	}

	pub fn ringbuffer(mut self, spec: &str) -> RingBufferInterceptBuilder<B> {
		let filter = accept(ObjectFilter::parse(spec), HookKind::RingBuffer, spec, &mut self.builder);
		RingBufferInterceptBuilder::new(self.builder, filter)
	}

	pub fn view(mut self, spec: &str) -> ViewInterceptBuilder<B> {
		let filter = accept(ObjectFilter::parse(spec), HookKind::View, spec, &mut self.builder);
		ViewInterceptBuilder::new(self.builder, filter)
	}

	pub fn namespace(mut self, spec: &str) -> NamespaceInterceptBuilder<B> {
		let filter = accept(NamespaceFilter::parse(spec), HookKind::Namespace, spec, &mut self.builder);
		NamespaceInterceptBuilder::new(self.builder, filter)
	}

	pub fn done(self) -> B {
		self.builder
	}
}

pub struct TableRowInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<ObjectFilter>,
}

pub struct RingBufferRowInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<ObjectFilter>,
}

pub struct TableInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<ObjectFilter>,
}

pub struct ViewInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<ObjectFilter>,
}

pub struct RingBufferInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<ObjectFilter>,
}

pub struct NamespaceInterceptBuilder<B: WithInterceptorBuilder> {
	builder: B,
	filter: Option<NamespaceFilter>,
}

fn accept<F>(
	parsed: Result<F, ValueError>,
	kind: HookKind,
	spec: &str,
	builder: &mut impl WithInterceptorBuilder,
) -> Option<F> {
	match parsed {
		Ok(filter) => {
			builder.interceptor_builder_mut().expect(HookTarget {
				kind,
				path: spec.to_string(),
			});
			Some(filter)
		}
		Err(error) => {
			builder.interceptor_builder_mut().reject(error);
			None
		}
	}
}
