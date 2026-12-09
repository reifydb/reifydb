// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{expression::Expression, value::column::write::check_digest_write_type};
use reifydb_evaluate::{
	expression::{context::EvalContext, eval::cast_value_for_write},
	tree::row::eval_constant,
};
use reifydb_value::{error::ValueError, value::Value};

pub(crate) fn evaluate_for_write(expression: &Expression, ctx: &EvalContext) -> Result<Value, ValueError> {
	let (field_type, value) = eval_constant(expression, ctx)?;
	let Some(target) = ctx.target.as_ref().map(|column| column.column_type()) else {
		return Ok(value);
	};
	let from = field_type.value_type.unwrap_or_else(|| value.get_type());
	if !matches!(value, Value::None { .. }) {
		check_digest_write_type(from.inner_type(), &target, expression.lazy_fragment())?;
	}
	cast_value_for_write(ctx, value, &from, target, &expression.lazy_fragment())
}
