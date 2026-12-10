// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::column::Column,
	value::{
		cast::{cast_none, cast_scalar},
		write::check_digest_write_type,
	},
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, value_type::type_spec::TypeSpec},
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
		if let Value::None {
			inner,
		} = value
		{
			return match column.constraint.is_optional() {
				true => cast_none(inner, &column.constraint.get_type(), &|| {
					Fragment::internal(&column.name)
				})
				.map_err(|e| with_row_note(e, source_name, row_idx)),
				false => Ok(Value::None {
					inner,
				}),
			};
		}
		self.cast(value, column).map_err(|e| with_row_note(e, source_name, row_idx))
	}

	fn cast(&self, value: Value, column: &Column) -> Result<Value, ValueError> {
		let target = column.constraint.get_type();
		let fragment = || Fragment::internal(&column.name);
		check_digest_write_type(
			&value.get_type(),
			&TypeSpec {
				value_type: target.clone(),
				optional: column.constraint.is_optional(),
			},
			fragment,
		)?;
		if value.get_type() == target {
			return Ok(value);
		}
		cast_scalar(&self.context(), value, target, &fragment)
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

pub(crate) fn with_row_note(mut error: ValueError, source_name: &str, row_idx: usize) -> ValueError {
	error.0.notes.push(format!("row {} of the bulk insert into `{}`", row_idx + 1, source_name));
	error
}
