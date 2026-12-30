// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_engine_api::error::EngineError;
use reifydb_model::{
	interface::{
		catalog::series::{Series, SeriesKey},
		evaluate::TargetColumn,
		resolved::column::ResolvedColumn,
	},
	value::{
		cast::{cast_none, cast_scalar},
		write::check_digest_write_type,
	},
};
use reifydb_rql_evaluate::expression::eval::loses_scale;
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	nodes::{InlineDataNode, PatchNode},
	query::QueryPlan,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::vm::volcano::query::{QueryContext, eval_context_from_query};

pub(crate) struct InputFragments(HashMap<String, Fragment>);

impl InputFragments {
	pub(crate) fn of(input: &QueryPlan) -> Self {
		let mut fragments = HashMap::new();
		collect_input_fragments(input, &mut fragments);
		Self(fragments)
	}

	pub(crate) fn column(&self, name: &str) -> Fragment {
		self.0.get(name).cloned().unwrap_or_else(|| Fragment::internal(name))
	}
}

fn collect_input_fragments(input: &QueryPlan, fragments: &mut HashMap<String, Fragment>) {
	match skip_extends(input) {
		QueryPlan::InlineData(inline) => collect_inline_fragments(inline, fragments),
		QueryPlan::Patch(patch) => collect_patch_fragments(patch, fragments),
		_ => (),
	}
}

fn skip_extends(input: &QueryPlan) -> &QueryPlan {
	let mut current = input;
	while let QueryPlan::Extend(extend) = current
		&& let Some(input) = &extend.input
	{
		current = input;
	}
	current
}

fn collect_inline_fragments(inline: &InlineDataNode, fragments: &mut HashMap<String, Fragment>) {
	for alias in inline.rows.rows().iter().flatten() {
		let name = alias.alias.name();
		fragments.entry(name.to_string()).or_insert_with(|| alias.fragment.with_text(name));
	}
}

fn collect_patch_fragments(patch: &PatchNode, fragments: &mut HashMap<String, Fragment>) {
	for assignment in &patch.assignments {
		if let Expression::Alias(alias) = assignment {
			fragments.entry(alias.alias.name().to_string()).or_insert_with(|| alias.alias.0.clone());
		}
	}
}

pub(crate) fn coerce_value_to_column_type(
	value: Value,
	target: ValueType,
	column: ResolvedColumn,
	ctx: &QueryContext,
) -> Result<Value, ValueError> {
	if let Value::None {
		inner,
	} = value
	{
		return if column.type_constraint().is_optional() {
			cast_none(inner, &target, &|| Fragment::internal("none"))
		} else {
			Err(EngineError::NoneNotAllowed {
				fragment: column.identifier().clone(),
				column: column.qualified_name(),
				column_type: target,
			}
			.into())
		};
	}

	if value.get_type() == target {
		return Ok(value);
	}

	if loses_scale(&value, &target) {
		return Ok(value);
	}

	let value_str = value.to_string();
	let target_spec = TypeSpec {
		value_type: target.clone(),
		optional: column.type_constraint().is_optional(),
	};

	let base = eval_context_from_query(ctx);
	let mut eval_ctx = base.with_eval_empty();
	eval_ctx.target = Some(TargetColumn::Resolved(column));
	check_digest_write_type(&value.get_type(), &target_spec, || Fragment::internal(&value_str))?;
	cast_scalar(&eval_ctx, value, target, &|| Fragment::internal(&value_str))
}

pub(crate) fn series_key(series: &Series, value: &Value) -> Result<Option<u64>, ValueError> {
	if matches!(value, Value::None { .. }) {
		return Ok(None);
	}
	let given = value.clone();
	let key = series.key_to_u64(given);
	if key.is_some() {
		return Ok(key);
	}
	let error = key_out_of_range(&series.key, value);
	Err(error)
}

pub(crate) fn key_out_of_range(key: &SeriesKey, value: &Value) -> ValueError {
	EngineError::SeriesKeyOutOfRange {
		column: key.column().to_string(),
		value: value.to_string(),
		fragment: Fragment::internal(value.to_string()),
	}
	.into()
}
