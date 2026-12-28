// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{
	bytes::{RowBuilder, read_shape_id},
	shape::{RowShape, RowShapeField, registered::RegisteredRowShape},
	view::{Row, RowBase, RowHeader, RowSlot},
};
use reifydb_model::{
	interface::{catalog::column::Column, change::Diff},
	internal_error,
};
use reifydb_value::error::ValueError;

use crate::operator::source::map_sides;

pub(crate) struct Aligner<'a> {
	columns: &'a [Column],
	last: Option<Alignment>,
}

struct Alignment {
	stored: RowShape,
	aligned: RegisteredRowShape,
	fields: Vec<Option<usize>>,
}

impl<'a> Aligner<'a> {
	pub(crate) fn new(columns: &'a [Column]) -> Self {
		Self {
			columns,
			last: None,
		}
	}

	pub(crate) fn align(&mut self, diff: Diff) -> Result<Option<Diff>, ValueError> {
		let Some(diff) = self.without_rewritten(diff) else {
			return Ok(None);
		};
		let sides = [diff.pre(), diff.post()];
		if sides.into_iter().flatten().flat_map(|rows| rows.iter()).all(|row| self.is_aligned(row)) {
			return Ok(Some(diff));
		}
		map_sides(diff, |rows| rows.iter().map(|row| self.align_row(row)).collect()).map(Some)
	}

	fn is_aligned(&self, row: &Row) -> bool {
		row.bases().iter().all(|base| {
			base.shape().columns().iter().zip(self.columns).all(|(stored, column)| *stored == column.id.0)
		})
	}

	fn align_row(&mut self, row: &Row) -> Result<Row, ValueError> {
		if self.is_aligned(row) {
			return Ok(row.clone());
		}
		let [base] = row.bases() else {
			return Err(internal_error!("a table row has {} bases instead of one", row.bases().len()));
		};
		if self.last.as_ref().is_none_or(|last| last.aligned.id() != read_shape_id(base.bytes())) {
			self.last = Some(self.alignment(base));
		}
		let Some(alignment) = &self.last else {
			return Err(internal_error!("a row shape was not aligned to the columns of its flow"));
		};
		let mut bytes = alignment.aligned.allocate_table();
		for (index, field) in alignment.fields.iter().enumerate() {
			match field {
				Some(field) if alignment.stored.is_defined(base.bytes(), *field) => {
					let value = alignment.stored.get_value(base.bytes(), *field);
					alignment.aligned.set_value(&mut bytes, index, &value)?;
				}
				_ => alignment.aligned.set_none(&mut bytes, index),
			}
		}
		if let Some(time) = alignment.stored.time(base.bytes()) {
			bytes.set_time(time);
		}
		let shape = alignment.aligned.shape().clone();
		let base = RowBase::new(bytes.freeze_bytes(), shape, row.row_number(0));
		let (_, overlay) = row.clone().into_parts();
		Ok(Row::single(base, overlay))
	}

	fn alignment(&self, base: &RowBase) -> Alignment {
		let stored = base.shape().clone();
		let positions = field_positions(&stored);
		let fields: Vec<Option<usize>> =
			self.columns.iter().map(|column| positions.get(&column.id.0).copied()).collect();
		let aligned = self
			.columns
			.iter()
			.zip(&fields)
			.map(|(column, field)| {
				let constraint = match field {
					Some(field) => &stored.fields()[*field].constraint,
					None => &column.constraint,
				};
				RowShapeField::new(column.name.clone(), constraint.clone())
			})
			.collect();
		let aligned = RowShape::new(stored.family(), aligned)
			.with_columns(self.columns.iter().map(|column| column.id.0).collect());
		Alignment {
			aligned: RegisteredRowShape::new(aligned, read_shape_id(base.bytes())),
			stored,
			fields,
		}
	}

	fn without_rewritten(&self, diff: Diff) -> Option<Diff> {
		let Diff::Update {
			pre,
			post,
			origin,
		} = &diff
		else {
			return Some(diff);
		};
		let kept: Vec<usize> =
			(0..post.len()).filter(|index| !self.is_rewritten(&pre[*index], &post[*index])).collect();
		if kept.len() == post.len() {
			return Some(diff);
		}
		if kept.is_empty() {
			return None;
		}
		let pick = |rows: &[Row]| kept.iter().map(|index| rows[*index].clone()).collect::<Vec<_>>();
		Some(Diff::update_with_origin(pick(pre), pick(post), origin.clone()))
	}

	fn is_rewritten(&self, pre: &Row, post: &Row) -> bool {
		let ([before], [after]) = (pre.bases(), post.bases()) else {
			return false;
		};
		let (before, after) = (before.shape(), after.shape());
		if before.columns() == after.columns() || after.columns().is_empty() {
			return false;
		}
		let (was_at, is_at) = (field_positions(before), field_positions(after));
		if before.columns().iter().all(|column| is_at.contains_key(column)) {
			return false;
		}
		let time = RowSlot::Header {
			base: 0,
			value: RowHeader::Time,
		};
		pre.value(time) == post.value(time)
			&& self.columns.iter().all(|column| {
				match (was_at.get(&column.id.0).copied(), is_at.get(&column.id.0).copied()) {
					(_, None) => true,
					(None, Some(field)) => !post.is_defined(base_slot(field)),
					(Some(was), Some(is)) => {
						let (was, is) = (base_slot(was), base_slot(is));
						pre.is_defined(was) == post.is_defined(is)
							&& (!pre.is_defined(was) || pre.value(was) == post.value(is))
					}
				}
			})
	}
}

fn field_positions(shape: &RowShape) -> HashMap<u64, usize> {
	shape.columns().iter().enumerate().map(|(index, column)| (*column, index)).collect()
}

fn base_slot(field: usize) -> RowSlot {
	RowSlot::Base {
		base: 0,
		index: field as u16,
	}
}
