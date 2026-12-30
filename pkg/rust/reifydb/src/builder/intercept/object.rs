// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_transaction_api::interceptor::{
	filter::{NamespaceFilter, ObjectFilter},
	filtered::{
		FilteredNamespacePostCreateInterceptor, FilteredNamespacePostUpdateInterceptor,
		FilteredNamespacePreDeleteInterceptor, FilteredNamespacePreUpdateInterceptor,
		FilteredRingBufferPostCreateInterceptor, FilteredRingBufferPreDeleteInterceptor,
		FilteredTablePostCreateInterceptor, FilteredTablePostUpdateInterceptor,
		FilteredTablePreDeleteInterceptor, FilteredTablePreUpdateInterceptor,
		FilteredViewPostCreateInterceptor, FilteredViewPreDeleteInterceptor,
	},
	interceptors::Interceptors,
	namespace::{
		NamespacePostCreateContext, NamespacePostUpdateContext, NamespacePreDeleteContext,
		NamespacePreUpdateContext,
	},
	ringbuffer::{RingBufferPostCreateContext, RingBufferPreDeleteContext},
	table::{TablePostCreateContext, TablePostUpdateContext, TablePreDeleteContext, TablePreUpdateContext},
	target::HookKind,
	view::{ViewPostCreateContext, ViewPreDeleteContext},
};
use reifydb_value::error::ValueError;

use crate::builder::intercept::{
	NamespaceInterceptBuilder, RingBufferInterceptBuilder, RingBufferRowInterceptBuilder, TableInterceptBuilder,
	TableRowInterceptBuilder, ViewInterceptBuilder, WithInterceptorBuilder, accept,
};

impl<B: WithInterceptorBuilder> TableInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<ObjectFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn post_create<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TablePostCreateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_post_create
				.add(Arc::new(FilteredTablePostCreateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TablePreUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_pre_update
				.add(Arc::new(FilteredTablePreUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn post_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TablePostUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_post_update
				.add(Arc::new(FilteredTablePostUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TablePreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_pre_delete
				.add(Arc::new(FilteredTablePreDeleteInterceptor::new(filter.clone(), f.clone())));
		});
		self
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

impl<B: WithInterceptorBuilder> ViewInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<ObjectFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn post_create<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut ViewPostCreateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.view_post_create
				.add(Arc::new(FilteredViewPostCreateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut ViewPreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.view_pre_delete
				.add(Arc::new(FilteredViewPreDeleteInterceptor::new(filter.clone(), f.clone())));
		});
		self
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

impl<B: WithInterceptorBuilder> RingBufferInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<ObjectFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn post_create<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferPostCreateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.ringbuffer_post_create
				.add(Arc::new(FilteredRingBufferPostCreateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferPreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.ringbuffer_pre_delete
				.add(Arc::new(FilteredRingBufferPreDeleteInterceptor::new(filter.clone(), f.clone())));
		});
		self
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

impl<B: WithInterceptorBuilder> NamespaceInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<NamespaceFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn post_create<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut NamespacePostCreateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.namespace_post_create
				.add(Arc::new(FilteredNamespacePostCreateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut NamespacePreUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.namespace_pre_update
				.add(Arc::new(FilteredNamespacePreUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn post_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut NamespacePostUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.namespace_post_update
				.add(Arc::new(FilteredNamespacePostUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut NamespacePreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.namespace_pre_delete
				.add(Arc::new(FilteredNamespacePreDeleteInterceptor::new(filter.clone(), f.clone())));
		});
		self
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
