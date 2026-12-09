// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, new_null_array};
use reifydb_value::{
	error::ValueError,
	util::kernel,
	value::value_type::{
		ValueType,
		field::{from_field, to_field},
	},
};

use crate::value::{
	batch::assemble,
	column::nulls::none_filler,
};
pub fn take_rows_or_none(batch: &RecordBatch, picks: &[Option<usize>]) -> Result<RecordBatch, ValueError> {
	kernel::rows_in_range(&picks.iter().flatten().copied().collect::<Vec<_>>(), batch.num_rows())?;
	let pairs: Vec<(usize, usize)> = picks.iter().map(|pick| pick.map_or((1, 0), |index| (0, index))).collect();
	let schema = batch.schema_ref();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let mut field_type = from_field(field)?;
		let filler = match &field_type.value_type {
			Some(ty) => none_filler(ty, array.data_type()),
			None => new_null_array(array.data_type(), 1),
		};
		let taken = kernel::picked(&[array.as_ref(), filler.as_ref()], &pairs);
		let field = match taken.logical_null_count() > 0 && !field.is_nullable() {
			true => {
				field_type.value_type =
					field_type.value_type.map(|value_type| ValueType::Option(Box::new(value_type)));
				Arc::new(to_field(field.name(), &field_type))
			}
			false => field.clone(),
		};
		columns.push((field, taken));
	}
	assemble(columns, schema.metadata().clone(), picks.len())
}
