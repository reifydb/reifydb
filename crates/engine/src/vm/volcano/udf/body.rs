// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	tree::row::{RowExpr, overlay_row},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};

use crate::vm::volcano::{
	query::QueryContext,
	udf::{
		bind::{Signature, constraint_field_type},
		guard::{BoundGuard, are_met, bind_guards},
	},
	udf_inline::stepped::Stepped,
};

struct CompiledStep {
	value: RowExpr,
	guards: Vec<BoundGuard>,
}

pub(crate) struct CompiledBody {
	steps: Vec<CompiledStep>,
	result: RowExpr,
}

impl CompiledBody {
	pub(crate) fn bind(
		stepped: &Stepped,
		parameters: Vec<(String, FieldType)>,
		signature: &Signature<'_>,
		eval_context: &EvalContext,
	) -> Result<Option<Self>, ValueError> {
		let mut columns = parameters;
		let mut steps = Vec::with_capacity(stepped.steps.len());
		for step in &stepped.steps {
			let guards = bind_guards(&step.guards, &columns)?;
			let layout = RowLayout::overlay(columns.iter().cloned())?;
			let Ok(value) = RowExpr::bind(&step.value, &layout, eval_context) else {
				return Ok(None);
			};
			columns.push((step.column.text().to_string(), value.field_type()?));
			steps.push(CompiledStep {
				value,
				guards,
			});
		}
		let Ok(result) = RowExpr::bind(&stepped.result, &RowLayout::overlay(columns)?, eval_context) else {
			return Ok(None);
		};
		let is_exact = result.field_type()? == constraint_field_type(signature.return_type);
		Ok(is_exact.then_some(Self {
			steps,
			result,
		}))
	}

	pub(crate) fn eval(&self, arguments: Vec<Value>, context: &QueryContext) -> Result<Value, ValueError> {
		let mut values = arguments;
		let mut growing = context.symbols.memory().growing();
		for step in &self.steps {
			let value = match are_met(&step.guards, &values) {
				true => step.value.eval(&overlay_row(values.iter().cloned()), &context.statement)?,
				false => Value::none(),
			};
			growing.add(&value)?;
			values.push(value);
		}
		self.result.eval(&overlay_row(values), &context.statement)
	}
}
