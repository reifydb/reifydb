// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_buffer::NullBuffer;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	factory::none_typed,
	nulls::{split_nulls, with_nulls},
};
use reifydb_routine_abi::{Routine, context::FunctionContext, error::RoutineError};
use reifydb_value::{
	util::bitmap,
	value::{column_view::ColumnView, value_type::ValueType},
};

pub(crate) struct Unwrapped {
	pub(crate) args: Vec<(FieldRef, ArrayRef)>,
	nulls: Option<NullBuffer>,
}

pub(crate) enum Options {
	AllNone((FieldRef, ArrayRef)),
	Rows(Unwrapped),
}

impl Unwrapped {
	pub(crate) fn is_defined(&self, row: usize) -> bool {
		self.nulls.as_ref().is_none_or(|nulls| row < nulls.len() && nulls.is_valid(row))
	}

	pub(crate) fn restore(self, result: (FieldRef, ArrayRef)) -> Result<(FieldRef, ArrayRef), RoutineError> {
		match self.nulls {
			Some(nulls) => {
				let validity = bitmap::resize(nulls.inner(), result.1.len());
				Ok(with_nulls(result, NullBuffer::new(validity))?)
			}
			None => Ok(result),
		}
	}
}

pub(crate) fn optional_return_type(value_type: ValueType, args: &[(ValueType, bool)]) -> ValueType {
	if args.iter().any(|(_, nullable)| *nullable) && !value_type.is_option() {
		ValueType::Option(Box::new(value_type))
	} else {
		value_type
	}
}

pub(crate) fn unwrap_options<'a, R>(
	routine: &R,
	ctx: &FunctionContext<'a>,
	args: &[(FieldRef, ArrayRef)],
) -> Result<Options, RoutineError>
where
	R: Routine<FunctionContext<'a>> + ?Sized,
{
	if !args.iter().any(|(field, _)| field.is_nullable()) {
		return Ok(Options::Rows(Unwrapped {
			args: args.to_vec(),
			nulls: None,
		}));
	}

	let mut combined: Option<NullBuffer> = None;
	let mut unwrapped = Vec::with_capacity(args.len());
	for column in args {
		let (inner, nulls) = split_nulls(column.clone())?;
		let nulls = nulls.and_then(|nulls| broadcast_nulls(nulls, ctx.row_count));
		if let Some(nulls) = nulls {
			combined = Some(match combined {
				Some(existing) => bitmap::and_nulls(&existing, &nulls),
				None => nulls,
			});
		}
		unwrapped.push(inner);
	}

	if let Some(ref nulls) = combined
		&& nulls.null_count() == nulls.len()
	{
		let mut input_types: Vec<(ValueType, bool)> = Vec::with_capacity(unwrapped.len());
		for column in &unwrapped {
			input_types.push((ColumnView::try_from(column)?.get_type(), true));
		}
		let result_type = routine.return_type_of(&input_types);
		return Ok(Options::AllNone(none_typed(&routine.info().name, result_type, ctx.row_count)));
	}

	Ok(Options::Rows(Unwrapped {
		args: unwrapped,
		nulls: combined,
	}))
}

fn broadcast_nulls(nulls: NullBuffer, row_count: usize) -> Option<NullBuffer> {
	if nulls.len() != 1 || row_count == 1 {
		return Some(nulls);
	}
	nulls.is_null(0).then(|| NullBuffer::new_null(row_count))
}
