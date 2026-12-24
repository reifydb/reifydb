// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::value::write::check_digest_write_type;
use reifydb_rql_evaluate::{
	expression::{context::EvalContext, eval::cast_value_for_write},
	tree::row::eval_constant,
};
use reifydb_rql_expression::Expression;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

pub(crate) fn evaluate_for_write(expression: &Expression, ctx: &EvalContext) -> Result<Value, ValueError> {
	let (field_type, value) = eval_constant(expression, ctx)?;
	let Some(target) = ctx.target.as_ref().map(|column| column.column_type()) else {
		return Ok(value);
	};
	let from = match field_type.value_type {
		ValueType::Any if field_type.optional => value.get_type(),
		value_type => value_type,
	};
	if !matches!(value, Value::None { .. }) {
		check_digest_write_type(&from, &target, expression.lazy_fragment())?;
	}
	cast_value_for_write(ctx, value, &from, target.value_type, &expression.lazy_fragment())
}
