// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_transaction_api::interceptor::{
	filter::{NamespaceFilter, ObjectFilter},
	filtered::{
		FilteredRingBufferRowPostDeleteInterceptor, FilteredRingBufferRowPostInsertInterceptor,
		FilteredRingBufferRowPostUpdateInterceptor, FilteredRingBufferRowPreDeleteInterceptor,
		FilteredRingBufferRowPreInsertInterceptor, FilteredRingBufferRowPreUpdateInterceptor,
		FilteredTableRowPostDeleteInterceptor, FilteredTableRowPostInsertInterceptor,
		FilteredTableRowPostUpdateInterceptor, FilteredTableRowPreDeleteInterceptor,
		FilteredTableRowPreInsertInterceptor, FilteredTableRowPreUpdateInterceptor,
	},
	interceptors::Interceptors,
	ringbuffer_row::{
		RingBufferRowPostDeleteContext, RingBufferRowPostInsertContext, RingBufferRowPostUpdateContext,
		RingBufferRowPreDeleteContext, RingBufferRowPreInsertContext, RingBufferRowPreUpdateContext,
	},
	table_row::{
		TableRowPostDeleteContext, TableRowPostInsertContext, TableRowPostUpdateContext,
		TableRowPreDeleteContext, TableRowPreInsertContext, TableRowPreUpdateContext,
	},
	target::HookKind,
};
use reifydb_value::error::ValueError;

use crate::builder::intercept::{
	NamespaceInterceptBuilder, RingBufferInterceptBuilder, RingBufferRowInterceptBuilder, TableInterceptBuilder,
	TableRowInterceptBuilder, ViewInterceptBuilder, WithInterceptorBuilder, accept,
};

impl<B: WithInterceptorBuilder> TableRowInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<ObjectFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn pre_insert<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPreInsertContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_pre_insert
				.add(Arc::new(FilteredTableRowPreInsertInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn post_insert<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPostInsertContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_post_insert
				.add(Arc::new(FilteredTableRowPostInsertInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPreUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_pre_update
				.add(Arc::new(FilteredTableRowPreUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn post_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPostUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_post_update
				.add(Arc::new(FilteredTableRowPostUpdateInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_pre_delete
				.add(Arc::new(FilteredTableRowPreDeleteInterceptor::new(filter.clone(), f.clone())));
		});
		self
	}

	pub fn post_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut TableRowPostDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors
				.table_row_post_delete
				.add(Arc::new(FilteredTableRowPostDeleteInterceptor::new(filter.clone(), f.clone())));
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

impl<B: WithInterceptorBuilder> RingBufferRowInterceptBuilder<B> {
	pub fn new(builder: B, filter: Option<ObjectFilter>) -> Self {
		Self {
			builder,
			filter,
		}
	}

	pub fn pre_insert<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPreInsertContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_pre_insert.add(Arc::new(
				FilteredRingBufferRowPreInsertInterceptor::new(filter.clone(), f.clone()),
			));
		});
		self
	}

	pub fn post_insert<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPostInsertContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_post_insert.add(Arc::new(
				FilteredRingBufferRowPostInsertInterceptor::new(filter.clone(), f.clone()),
			));
		});
		self
	}

	pub fn pre_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPreUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_pre_update.add(Arc::new(
				FilteredRingBufferRowPreUpdateInterceptor::new(filter.clone(), f.clone()),
			));
		});
		self
	}

	pub fn post_update<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPostUpdateContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_post_update.add(Arc::new(
				FilteredRingBufferRowPostUpdateInterceptor::new(filter.clone(), f.clone()),
			));
		});
		self
	}

	pub fn pre_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPreDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_pre_delete.add(Arc::new(
				FilteredRingBufferRowPreDeleteInterceptor::new(filter.clone(), f.clone()),
			));
		});
		self
	}

	pub fn post_delete<F>(mut self, f: F) -> Self
	where
		F: Fn(&mut RingBufferRowPostDeleteContext) -> Result<(), ValueError> + Send + Sync + Clone + 'static,
	{
		let Some(filter) = self.filter.clone() else {
			return self;
		};
		let builder = self.builder.interceptor_builder_mut();
		*builder = mem::take(builder).add_factory(move |interceptors: &mut Interceptors| {
			interceptors.ringbuffer_row_post_delete.add(Arc::new(
				FilteredRingBufferRowPostDeleteInterceptor::new(filter.clone(), f.clone()),
			));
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
