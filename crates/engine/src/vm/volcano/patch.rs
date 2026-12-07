// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::{
		evaluate::TargetColumn,
		resolved::{column::ResolvedColumn, object::ResolvedObject},
	},
	value::{
		batch::mark_tag_columns,
		column::{headers::ColumnHeaders, write::check_digest_write},
	},
};
use reifydb_evaluate::{
	expression::{context::EvalContext, eval::cast_for_write},
	tree::ResolvedExpr,
};
use reifydb_extension::transform::{Transform, context::TransformContext};
use reifydb_rql::expression::variant::resolve_enum_equality;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	value::{column_view::ColumnView, sumtype::SumTypeId, system_columns::user_columns},
};
use tracing::instrument;

use super::{NoopNode, user_header_names, with_system_headers, with_user_columns};
use crate::vm::volcano::{
	inline::{
		enum_param::{enum_operand, take_flat_fields},
		sumtype::{expand_aliases, expand_sumtype_assignment},
	},
	query::{QueryContext, QueryNode, eval_context_from_transform},
	udf::{UdfEvalNode, strip_udf_columns},
};

pub(crate) struct PatchNode {
	input: Box<dyn QueryNode>,
	expressions: Vec<Expression>,
	source: Option<ResolvedObject>,
	udf_names: Vec<String>,
	headers: Option<ColumnHeaders>,
	context: Option<(Arc<QueryContext>, Vec<ResolvedExpr>)>,
	tag_marks: HashMap<String, SumTypeId>,
}

impl PatchNode {
	pub fn new(input: Box<dyn QueryNode>, expressions: Vec<Expression>, source: Option<ResolvedObject>) -> Self {
		Self {
			input,
			expressions,
			source,
			udf_names: Vec::new(),
			headers: None,
			context: None,
			tag_marks: HashMap::new(),
		}
	}
}

impl QueryNode for PatchNode {
	#[instrument(name = "volcano::patch::initialize", level = "trace", skip_all)]
	fn initialize<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &QueryContext) -> Result<(), ValueError> {
		if let Some(source) = ctx.source.as_ref().or(self.source.as_ref()) {
			let (expressions, mut fields) = take_flat_fields(
				ctx,
				rx,
				Some(source),
				mem::take(&mut self.expressions),
				|expr: &Expression| match expr {
					Expression::Alias(alias_expr) => Some(alias_expr),
					_ => None,
				},
				|expr| match expr {
					Expression::Alias(alias_expr) => alias_expr,
					_ => unreachable!(),
				},
			)?;
			(self.expressions, _) = expand_aliases(expressions, |alias_expr, expanded| {
				expand_sumtype_assignment(
					ctx,
					rx,
					source,
					alias_expr,
					expanded,
					&mut self.tag_marks,
					&mut fields,
				)
			})?;
		}
		if let Some(source) = self.source.as_ref() {
			for expr in &mut self.expressions {
				resolve_enum_equality(expr, source, &ctx.services.catalog, rx, &mut |e| {
					enum_operand(ctx, e)
				})?;
			}
		}
		let (input, expressions, udf_names) = UdfEvalNode::wrap_if_needed(
			mem::replace(&mut self.input, Box::new(NoopNode)),
			&self.expressions,
			&ctx.symbols,
		);
		self.input = input;
		self.expressions = expressions;
		self.udf_names = udf_names;

		let lowered = self.expressions.iter().map(|e| ResolvedExpr::new(e.clone(), "patch")).collect();
		self.context = Some((Arc::new(ctx.clone()), lowered));
		self.input.initialize(rx, ctx)?;
		Ok(())
	}

	#[instrument(name = "volcano::patch::next", level = "trace", skip_all)]
	fn next<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		reifydb_assertions! {
			assert!(self.context.is_some(), "PatchNode::next() called before initialize()");
		}

		if let Some(columns) = self.input.next(rx, ctx)? {
			let stored_ctx = &self.context.as_ref().unwrap().0;
			let transform_ctx = TransformContext {
				routines: &ctx.services.routines,
				runtime_context: &stored_ctx.services.runtime_context,
				params: &stored_ctx.params,
				statement: stored_ctx.statement,
			};
			let result = self.apply(&transform_ctx, columns)?;

			if self.headers.is_none() {
				self.headers = Some(ColumnHeaders::from_batch(&result));
			}

			let result = strip_udf_columns(result, &self.udf_names)?;
			Ok(Some(mark_tag_columns(result, &self.tag_marks)?))
		} else {
			Ok(None)
		}
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		if let Some(ref headers) = self.headers {
			return Some(headers.clone());
		}

		let input_headers = self.input.headers()?;
		let patch_names: Vec<Fragment> = self.expressions.iter().map(display_label).collect();

		let mut result = Vec::new();
		for col in &user_header_names(&input_headers) {
			if let Some(patch_idx) = patch_names.iter().position(|n| n.text() == col.text()) {
				result.push(patch_names[patch_idx].clone());
			} else {
				result.push(col.clone());
			}
		}

		for patch_name in &patch_names {
			if !result.iter().any(|h| h.text() == patch_name.text()) {
				result.push(patch_name.clone());
			}
		}

		Some(with_system_headers(result, &input_headers))
	}
}

impl Transform for PatchNode {
	fn apply(&self, ctx: &TransformContext, input: RecordBatch) -> Result<RecordBatch, ValueError> {
		let (stored_ctx, lowered) =
			self.context.as_ref().expect("PatchNode::apply() called before initialize()");

		let row_count = input.num_rows();

		let patch_names: Vec<Fragment> = self.expressions.iter().map(display_label).collect();

		let session = eval_context_from_transform(ctx, stored_ctx);
		let mut patch_columns = Vec::with_capacity(self.expressions.len());
		let mut contexts = Vec::with_capacity(lowered.len());
		for expr in &self.expressions {
			let mut exec_ctx = Self::eval_context(&session, &input, row_count);

			if let (Expression::Alias(alias_expr), Some(source)) = (expr, &stored_ctx.source) {
				let alias_name = alias_expr.alias.name();

				if let Some(table_column) = source.columns().iter().find(|col| col.name == alias_name) {
					let column_ident = Fragment::internal(&table_column.name);
					let resolved_column =
						ResolvedColumn::new(column_ident, source.clone(), table_column.clone());
					exec_ctx.target = Some(TargetColumn::Resolved(resolved_column));
				}
			}

			contexts.push(exec_ctx);
		}

		let columns = Self::eval_patches(lowered, &contexts)?;
		for ((expr, exec_ctx), mut column) in self.expressions.iter().zip(&contexts).zip(columns) {
			if let Some(target_type) = exec_ctx.target.as_ref().map(|t| t.column_type()) {
				let view = ColumnView::try_from(&column)?;
				if view.get_type() != target_type {
					check_digest_write(&view, &target_type, expr.lazy_fragment())?;
					column = cast_for_write(exec_ctx, &view, target_type, &expr.lazy_fragment())?;
				}
			}

			patch_columns.push(column);
		}

		Self::merge(input, &patch_names, patch_columns)
	}
}

impl PatchNode {
	#[instrument(level = "trace", skip_all, name = "volcano::patch::eval_context")]
	fn eval_context<'e>(session: &EvalContext<'e>, input: &RecordBatch, row_count: usize) -> EvalContext<'e> {
		session.with_eval(input.clone(), row_count)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::patch::eval")]
	fn eval_patches(
		lowered: &[ResolvedExpr],
		contexts: &[EvalContext],
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let pairs: Vec<(&ResolvedExpr, &EvalContext)> = lowered.iter().zip(contexts).collect();
		ResolvedExpr::evaluate_each_in(&pairs)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::patch::merge")]
	fn merge(
		input: RecordBatch,
		patch_names: &[Fragment],
		patch_columns: Vec<(FieldRef, ArrayRef)>,
	) -> Result<RecordBatch, ValueError> {
		let mut result_columns: Vec<(FieldRef, ArrayRef)> = Vec::new();

		for (original_field, original_data) in user_columns(&input) {
			let original_name_text = original_field.name().as_str();

			if let Some(patch_idx) = patch_names.iter().position(|n| n.text() == original_name_text) {
				result_columns.push(patch_columns[patch_idx].clone());
			} else {
				result_columns.push((original_field.clone(), original_data.clone()));
			}
		}

		for (patch_idx, patch_name) in patch_names.iter().enumerate() {
			if !result_columns.iter().any(|(field, _)| field.name() == patch_name.text()) {
				result_columns.push(patch_columns[patch_idx].clone());
			}
		}

		with_user_columns(result_columns, &input)
	}
}
