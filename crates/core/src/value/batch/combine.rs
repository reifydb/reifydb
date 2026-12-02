// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use arrow_select::concat::{concat as concat_arrays, concat_batches};
use reifydb_value::{
	error::ValueError,
	value::{column_view::ColumnView, value_type::field::from_field},
};

use crate::{
	error::CoreError,
	internal_err,
	value::{
		batch::{assemble, empty_batch, frame_error, mark_field},
		column::builder::ColumnBuilder,
	},
};
pub fn append(left: &RecordBatch, right: &RecordBatch) -> Result<RecordBatch, ValueError> {
	concat(&[left.clone(), right.clone()])
}

pub fn concat(batches: &[RecordBatch]) -> Result<RecordBatch, ValueError> {
	let mut parts: Vec<&RecordBatch> = Vec::with_capacity(batches.len());
	for batch in batches {
		match parts.first() {
			None => parts.push(batch),
			Some(_) if batch.num_rows() == 0 => {}
			Some(lead) if lead.num_columns() == 0 => parts = vec![batch],
			Some(lead) => {
				check_joinable(lead, batch)?;
				parts.push(batch);
			}
		}
	}
	let Some((lead, rest)) = parts.split_first() else {
		return Ok(empty_batch());
	};
	if rest.is_empty() {
		return Ok((*lead).clone());
	}
	let schema = lead.schema_ref();
	if rest.iter().all(|part| part.schema_ref() == schema) {
		return concat_batches(schema, parts.iter().copied()).map_err(frame_error);
	}
	let mut columns = Vec::with_capacity(lead.num_columns());
	for index in 0..lead.num_columns() {
		let views = parts
			.iter()
			.map(|part| ColumnView::try_from((part.column(index), part.schema_ref().field(index))))
			.collect::<Result<Vec<_>, ValueError>>()?;
		columns.push(unify(schema.field(index).name(), &views)?);
	}
	assemble(columns, schema.metadata().clone(), parts.iter().map(|part| part.num_rows()).sum())
}

pub fn concat_columns(columns: &[(FieldRef, ArrayRef)]) -> Result<(FieldRef, ArrayRef), ValueError> {
	let Some(((field, array), rest)) = columns.split_first() else {
		return internal_err!("concat_columns needs at least one column");
	};
	if rest.is_empty() {
		return Ok((field.clone(), array.clone()));
	}
	if rest.iter().all(|(other, _)| other == field) {
		let arrays: Vec<&dyn Array> = columns.iter().map(|(_, array)| array.as_ref()).collect();
		return Ok((field.clone(), concat_arrays(&arrays).map_err(frame_error)?));
	}
	let views = columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
	unify(field.name(), &views)
}

fn check_joinable(lead: &RecordBatch, part: &RecordBatch) -> Result<(), ValueError> {
	if lead.num_columns() != part.num_columns() {
		return Err(CoreError::FrameError {
			message: "mismatched column count".to_string(),
		}
		.into());
	}
	for (index, (lead_field, part_field)) in
		lead.schema_ref().fields().iter().zip(part.schema_ref().fields()).enumerate()
	{
		if lead_field.name() != part_field.name() {
			return Err(CoreError::FrameError {
				message: format!(
					"column name mismatch at index {}: '{}' vs '{}'",
					index,
					lead_field.name(),
					part_field.name(),
				),
			}
			.into());
		}
	}
	Ok(())
}

fn unify(name: &str, views: &[ColumnView]) -> Result<(FieldRef, ArrayRef), ValueError> {
	let Some((lead, rest)) = views.split_first() else {
		return internal_err!("column {} has no parts to concat", name);
	};
	let mut builder = ColumnBuilder::from_view(lead);
	for view in rest {
		builder.extend(view)?;
	}
	let (field, array) = builder.finish(name);
	let sumtype = from_field(lead.field)?.sumtype;
	let shared = rest
		.iter()
		.map(|view| from_field(view.field).map(|t| t.sumtype == sumtype))
		.collect::<Result<Vec<_>, ValueError>>()?;
	match sumtype {
		Some(id) if shared.into_iter().all(|same| same) => Ok((mark_field(&field, id)?, array)),
		_ => Ok((field, array)),
	}
}
