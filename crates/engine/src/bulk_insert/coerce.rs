// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	interface::catalog::column::Column,
	value::{
		cast::{cast_none, cast_scalar},
		write::check_digest_write_type,
	},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub(crate) struct RowCoercer {
	ctx: Arc<TransactionContext>,
	routines: Routines,
	symbols: SymbolTable,
}

impl RowCoercer {
	pub(crate) fn new(ctx: Arc<TransactionContext>) -> Self {
		Self {
			ctx,
			routines: Routines::empty(),
			symbols: SymbolTable::new(),
		}
	}

	pub(crate) fn coerce(
		&self,
		value: Value,
		column: &Column,
		source_name: &str,
		row_idx: usize,
	) -> Result<Value, ValueError> {
		match self.convert(value, column) {
			Ok(converted) => Ok(converted),
			Err(error) => refuse_row(error, source_name, row_idx),
		}
	}

	fn convert(&self, value: Value, column: &Column) -> Result<Value, ValueError> {
		match value {
			Value::None {
				inner,
			} => convert_none(inner, column),
			value => self.cast(value, column),
		}
	}

	fn cast(&self, value: Value, column: &Column) -> Result<Value, ValueError> {
		check_column_type(&value, column)?;
		let target = column.constraint.get_type();
		if value.get_type() == target {
			return Ok(value);
		}
		let context = self.context();
		cast_value(&context, value, target, column)
	}

	fn context(&self) -> EvalContext<'_> {
		EvalContext {
			params: &Params::None,
			symbols: &self.symbols,
			routines: &self.routines,
			runtime_context: &self.ctx.runtime,
			statement: &self.ctx.statement,
			identity: self.ctx.identity.current,
			target: None,
			take: None,
		}
	}
}

fn convert_none(inner: ValueType, column: &Column) -> Result<Value, ValueError> {
	match column.constraint.is_optional() {
		true => cast_none(inner, &column.constraint.get_type(), &|| Fragment::internal(&column.name)),
		false => Ok(Value::None {
			inner,
		}),
	}
}

fn check_column_type(value: &Value, column: &Column) -> Result<(), ValueError> {
	let written = TypeSpec {
		value_type: column.constraint.get_type(),
		optional: column.constraint.is_optional(),
	};
	check_digest_write_type(&value.get_type(), &written, || Fragment::internal(&column.name))
}

fn cast_value(
	context: &EvalContext<'_>,
	value: Value,
	target: ValueType,
	column: &Column,
) -> Result<Value, ValueError> {
	cast_scalar(context, value, target, &|| Fragment::internal(&column.name))
}

fn refuse_row(error: ValueError, source_name: &str, row: usize) -> Result<Value, ValueError> {
	let noted = with_row_note(error, source_name, row);
	Err(noted)
}

pub(crate) fn with_row_note(mut error: ValueError, source_name: &str, row_idx: usize) -> ValueError {
	error.0.notes.push(format!("row {} of the bulk insert into `{}`", row_idx + 1, source_name));
	error
}
