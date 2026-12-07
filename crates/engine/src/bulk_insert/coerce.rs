// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::{
	interface::catalog::column::Column,
	value::{
		batch::empty_batch,
		column::{
			cast::cast_column_data,
			factory::from_one,
			write::{check_digest_write, check_digest_write_type},
		},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, column_view::ColumnView},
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
		if matches!(value, Value::None { .. }) {
			return Ok(value);
		}
		self.cast(value, column).map_err(|e| with_row_note(e, source_name, row_idx))
	}

	pub(crate) fn cast_column(
		&self,
		view: &ColumnView<'_>,
		column: &Column,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let target = column.constraint.get_type();
		let fragment = || Fragment::internal(&column.name);
		check_digest_write(view, &target, fragment)?;
		cast_column_data(&self.context(view.len()), view, target.inner_type().clone(), fragment)
	}

	fn cast(&self, value: Value, column: &Column) -> Result<Value, ValueError> {
		let target = column.constraint.get_type();
		let fragment = || Fragment::internal(&column.name);
		check_digest_write_type(&value.get_type(), &target, fragment)?;
		let cast_target = target.inner_type().clone();
		if value.get_type() == cast_target {
			return Ok(value);
		}
		let column = from_one("value", value);
		let casted =
			cast_column_data(&self.context(1), &ColumnView::try_from(&column)?, cast_target, fragment)?;
		Ok(ColumnView::try_from(&casted)?.get_value(0))
	}

	fn context(&self, row_count: usize) -> EvalContext<'_> {
		EvalContext {
			params: &Params::None,
			symbols: &self.symbols,
			routines: &self.routines,
			runtime_context: &self.ctx.runtime,
			statement: &self.ctx.statement,
			identity: self.ctx.identity.current,
			batch: empty_batch(),
			row_count,
			target: None,
			take: None,
		}
	}
}

pub(crate) fn with_row_note(mut error: ValueError, source_name: &str, row_idx: usize) -> ValueError {
	error.0.notes.push(format!("row {} of the bulk insert into `{}`", row_idx + 1, source_name));
	error
}
