// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::new_empty_array;
use arrow_schema::{FieldRef, Schema};
use reifydb_core::{expression::Expression, internal_error, value::column::factory::rename};
use reifydb_routine_abi::value_call::rows_batch;
use reifydb_value::error::ValueError;

use crate::{
	expression::{compile::type_column, context::EvalContext},
	tree::{
		Layout,
		batch::{Argument, Direct, collect, column_type, nested, splice_key},
		bind::{Stop, bind},
		field_of,
	},
};

pub(crate) fn direct_field(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	let direct = Direct::new(ctx, operator, expression)?;
	direct.function.arity().check(&direct.call.func.0, direct.call.args.len())?;
	let mut types = Vec::with_capacity(direct.arguments.len());
	for (argument, expression) in direct.arguments.iter().zip(&direct.call.args) {
		let column = match argument {
			Argument::Resolved(_) => {
				let field = field_of(expression, operator, layout, ctx)?;
				let array = new_empty_array(field.data_type());
				(field, array)
			}
			Argument::Type(ty, fragment) => type_column(0, ty, fragment),
		};
		types.push(column_type(&column)?);
	}
	let output = direct.function.generate_output(&direct.call.func.0, &types);
	let generated = rows_batch(&output, &[])?;
	let Some(field) = generated.schema_ref().fields().first() else {
		return Err(internal_error!("{} declared no output column", direct.label));
	};
	let column = rename((field.clone(), new_empty_array(field.data_type())), &direct.label);
	Ok(match &direct.alias {
		Some(alias) => rename(column, alias).0,
		None => column.0,
	})
}

pub(crate) fn spliced_field(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	let mut found = Vec::new();
	collect(ctx, expression, &mut found);
	let mut fields: Vec<FieldRef> = layout.batch().schema_ref().fields().iter().cloned().collect();
	for call in found {
		let field = direct_field(&Expression::Call(call.clone()), operator, layout, ctx)?;
		fields.push(rename((field.clone(), new_empty_array(field.data_type())), &splice_key(&call)).0);
	}
	let spliced = Layout::of(Arc::new(Schema::new(fields)));
	match bind(expression, &spliced, ctx) {
		Ok(tree) => Ok(tree.field().clone()),
		Err(Stop::Error(error)) => Err(error),
		Err(Stop::RowChanging {
			name,
			fragment,
		}) => Err(nested(name, fragment)),
	}
}
