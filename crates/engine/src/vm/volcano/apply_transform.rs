// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::error::diagnostic::query::unknown_apply_operator;
use reifydb_extension::transform::{Transform, context::TransformContext};
use reifydb_routine_abi::value_call::{collect_batch, split_batch};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::vm::volcano::{
	border::next_batch,
	layout::NO_COLUMNS,
	query::{QueryContext, QueryNode},
	scan::stored::split_against,
};

pub(crate) struct ApplyTransformNode {
	input: Box<dyn QueryNode>,
	transform: Box<dyn Transform>,
	context: Arc<QueryContext>,
	layout: RowLayout,
	ready: VecDeque<Row>,
}

impl ApplyTransformNode {
	pub fn new(
		input: Box<dyn QueryNode>,
		transform: Box<dyn Transform>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let empty = collect_batch(input.layout(), &[])?;
		let probed = transform.apply(&transform_context(&context), empty)?;
		let (layout, _) = split_batch(&probed)?;
		Ok(Self {
			input,
			transform,
			context,
			layout,
			ready: VecDeque::new(),
		})
	}
}

fn transform_context(context: &QueryContext) -> TransformContext<'_> {
	TransformContext {
		routines: &context.services.routines,
		runtime_context: &context.services.runtime_context,
		params: &context.params,
		statement: context.statement,
	}
}

impl QueryNode for ApplyTransformNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::apply_transform::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		loop {
			if let Some(row) = self.ready.pop_front() {
				return Ok(Some(row));
			}
			let Some(columns) = next_batch(&mut self.input, rx, ctx)? else {
				return Ok(None);
			};
			let result = self.transform.apply(&transform_context(&self.context), columns)?;
			self.ready = split_against(&self.layout, &result, "a transform result")?;
		}
	}
}

pub(crate) struct UnknownTransformNode {
	operator: Fragment,
}

impl UnknownTransformNode {
	pub fn new(operator: Fragment) -> Self {
		Self {
			operator,
		}
	}
}

impl QueryNode for UnknownTransformNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Err(ValueError(Box::new(unknown_apply_operator(self.operator.clone()))))
	}
}
