// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use super::{
	filter::{NamespaceFilter, ObjectFilter},
	namespace::{
		NamespacePostCreateContext, NamespacePostCreateInterceptor, NamespacePostUpdateContext,
		NamespacePostUpdateInterceptor, NamespacePreDeleteContext, NamespacePreDeleteInterceptor,
		NamespacePreUpdateContext, NamespacePreUpdateInterceptor,
	},
	ringbuffer::{
		RingBufferPostCreateContext, RingBufferPostCreateInterceptor, RingBufferPreDeleteContext,
		RingBufferPreDeleteInterceptor,
	},
	ringbuffer_row::{
		RingBufferRowPostDeleteContext, RingBufferRowPostDeleteInterceptor, RingBufferRowPostInsertContext,
		RingBufferRowPostInsertInterceptor, RingBufferRowPostUpdateContext, RingBufferRowPostUpdateInterceptor,
		RingBufferRowPreDeleteContext, RingBufferRowPreDeleteInterceptor, RingBufferRowPreInsertContext,
		RingBufferRowPreInsertInterceptor, RingBufferRowPreUpdateContext, RingBufferRowPreUpdateInterceptor,
	},
	table::{
		TablePostCreateContext, TablePostCreateInterceptor, TablePostUpdateContext, TablePostUpdateInterceptor,
		TablePreDeleteContext, TablePreDeleteInterceptor, TablePreUpdateContext, TablePreUpdateInterceptor,
	},
	table_row::{
		TableRowPostDeleteContext, TableRowPostDeleteInterceptor, TableRowPostInsertContext,
		TableRowPostInsertInterceptor, TableRowPostUpdateContext, TableRowPostUpdateInterceptor,
		TableRowPreDeleteContext, TableRowPreDeleteInterceptor, TableRowPreInsertContext,
		TableRowPreInsertInterceptor, TableRowPreUpdateContext, TableRowPreUpdateInterceptor,
	},
	view::{ViewPostCreateContext, ViewPostCreateInterceptor, ViewPreDeleteContext, ViewPreDeleteInterceptor},
};

macro_rules! define_filtered_interceptor {
	(
		$wrapper_name:ident,
		$trait_name:ident,
		$context_type:ident,
		$filter_type:ident,
		|$ctx:ident, $filter:ident| $matches:expr
	) => {
		pub struct $wrapper_name<F>
		where
			F: for<'a> Fn(&mut $context_type<'a>) -> Result<(), ValueError> + Send + Sync,
		{
			filter: $filter_type,
			handler: F,
		}

		impl<F> $wrapper_name<F>
		where
			F: for<'a> Fn(&mut $context_type<'a>) -> Result<(), ValueError> + Send + Sync,
		{
			pub fn new(filter: $filter_type, handler: F) -> Self {
				Self {
					filter,
					handler,
				}
			}
		}

		impl<F> Clone for $wrapper_name<F>
		where
			F: for<'a> Fn(&mut $context_type<'a>) -> Result<(), ValueError> + Send + Sync + Clone,
		{
			fn clone(&self) -> Self {
				Self {
					filter: self.filter.clone(),
					handler: self.handler.clone(),
				}
			}
		}

		impl<F> $trait_name for $wrapper_name<F>
		where
			F: for<'a> Fn(&mut $context_type<'a>) -> Result<(), ValueError> + Send + Sync,
		{
			fn intercept<'a>(&self, $ctx: &mut $context_type<'a>) -> Result<(), ValueError> {
				let $filter = &self.filter;
				if $matches {
					(self.handler)($ctx)
				} else {
					Ok(())
				}
			}
		}
	};
}

define_filtered_interceptor!(
	FilteredTableRowPreInsertInterceptor,
	TableRowPreInsertInterceptor,
	TableRowPreInsertContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTableRowPostInsertInterceptor,
	TableRowPostInsertInterceptor,
	TableRowPostInsertContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTableRowPreUpdateInterceptor,
	TableRowPreUpdateInterceptor,
	TableRowPreUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTableRowPostUpdateInterceptor,
	TableRowPostUpdateInterceptor,
	TableRowPostUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTableRowPreDeleteInterceptor,
	TableRowPreDeleteInterceptor,
	TableRowPreDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTableRowPostDeleteInterceptor,
	TableRowPostDeleteInterceptor,
	TableRowPostDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPreInsertInterceptor,
	RingBufferRowPreInsertInterceptor,
	RingBufferRowPreInsertContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPostInsertInterceptor,
	RingBufferRowPostInsertInterceptor,
	RingBufferRowPostInsertContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPreUpdateInterceptor,
	RingBufferRowPreUpdateInterceptor,
	RingBufferRowPreUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPostUpdateInterceptor,
	RingBufferRowPostUpdateInterceptor,
	RingBufferRowPostUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPreDeleteInterceptor,
	RingBufferRowPreDeleteInterceptor,
	RingBufferRowPreDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferRowPostDeleteInterceptor,
	RingBufferRowPostDeleteInterceptor,
	RingBufferRowPostDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredViewPostCreateInterceptor,
	ViewPostCreateInterceptor,
	ViewPostCreateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredViewPreDeleteInterceptor,
	ViewPreDeleteInterceptor,
	ViewPreDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTablePostCreateInterceptor,
	TablePostCreateInterceptor,
	TablePostCreateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTablePreUpdateInterceptor,
	TablePreUpdateInterceptor,
	TablePreUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTablePostUpdateInterceptor,
	TablePostUpdateInterceptor,
	TablePostUpdateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredTablePreDeleteInterceptor,
	TablePreDeleteInterceptor,
	TablePreDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferPostCreateInterceptor,
	RingBufferPostCreateInterceptor,
	RingBufferPostCreateContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredRingBufferPreDeleteInterceptor,
	RingBufferPreDeleteInterceptor,
	RingBufferPreDeleteContext,
	ObjectFilter,
	|ctx, filter| filter.matches(ctx.namespace, ctx.name)
);

define_filtered_interceptor!(
	FilteredNamespacePostCreateInterceptor,
	NamespacePostCreateInterceptor,
	NamespacePostCreateContext,
	NamespaceFilter,
	|ctx, filter| filter.matches(ctx.post.name())
);

define_filtered_interceptor!(
	FilteredNamespacePreUpdateInterceptor,
	NamespacePreUpdateInterceptor,
	NamespacePreUpdateContext,
	NamespaceFilter,
	|ctx, filter| filter.matches(ctx.pre.name())
);

define_filtered_interceptor!(
	FilteredNamespacePostUpdateInterceptor,
	NamespacePostUpdateInterceptor,
	NamespacePostUpdateContext,
	NamespaceFilter,
	|ctx, filter| filter.matches(ctx.pre.name())
);

define_filtered_interceptor!(
	FilteredNamespacePreDeleteInterceptor,
	NamespacePreDeleteInterceptor,
	NamespacePreDeleteContext,
	NamespaceFilter,
	|ctx, filter| filter.matches(ctx.pre.name())
);
