// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod partition;
pub mod table;
pub mod view;

use std::sync::{Arc, LazyLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, SHAPE_HEADER_SIZE, SourceRowBuilder, read_created_at, read_storage_time},
		shape::{RowFamily, RowShape},
	},
};
use reifydb_core::{
	interface::{catalog::column::Column as CatalogColumn, evaluate::TargetColumn},
	value::{
		batch::empty_batch,
		column::{cast::cast_column_data, factory::none_typed, write::check_digest_write},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{
		column_view::{ColumnView, ViewData},
		datetime::DateTime,
		identity::IdentityId,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{created_at, time, updated_at, user_columns},
		value_type::field::{from_field, to_field},
	},
};

use crate::{error::FlowSinkError, operator::with_system_columns_of, txn::FlowGet};

static EMPTY_PARAMS: Params = Params::None;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowWrite {
	pub partition: Option<Partition>,
	pub row: RowNumber,
	pub key: EncodedKey,
	pub time: Option<DateTime>,
}

impl RowWrite {
	pub fn of(partition: Option<Partition>, row: RowNumber, key: EncodedKey, bytes: &[u8]) -> Self {
		Self {
			partition,
			row,
			key,
			time: read_storage_time(bytes),
		}
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowWrites {
	pub cleared: Vec<(Option<Partition>, RowNumber)>,
	pub written: Vec<RowWrite>,
}

impl RowWrites {
	pub fn is_empty(&self) -> bool {
		self.cleared.is_empty() && self.written.is_empty()
	}
}
static EMPTY_SYMBOL_TABLE: LazyLock<SymbolTable> = LazyLock::new(SymbolTable::new);
static EMPTY_ROUTINES: LazyLock<Routines> = LazyLock::new(Routines::empty);

pub fn coerce_columns(
	columns: &RecordBatch,
	target_columns: &[CatalogColumn],
	runtime_context: &RuntimeContext,
) -> Result<RecordBatch, ValueError> {
	let row_count = columns.num_rows();
	if row_count == 0 {
		return Ok(empty_batch());
	}

	if target_columns.is_empty() {
		return Ok(columns.clone());
	}

	let user: Vec<(&FieldRef, &ArrayRef)> = user_columns(columns).collect();
	if user.len() == target_columns.len() {
		let mut unchanged = true;
		for ((field, array), target_col) in user.iter().zip(target_columns) {
			if field.name() != target_col.name.as_str()
				|| ColumnView::try_from((*array, field.as_ref()))?.get_type()
					!= target_col.constraint.get_type()
			{
				unchanged = false;
				break;
			}
		}
		if unchanged {
			return Ok(columns.clone());
		}
	}

	let mut result_columns = Vec::with_capacity(target_columns.len());

	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let session = EvalContext {
		params: &EMPTY_PARAMS,
		symbols: &EMPTY_SYMBOL_TABLE,
		routines: &EMPTY_ROUTINES,
		runtime_context,
		statement: &statement,
		identity: IdentityId::system(),
		batch: empty_batch(),
		row_count: 1,
		target: None,
		take: None,
	};
	let mut ctx = session.with_eval(columns.clone(), row_count);

	for target_col in target_columns {
		let target_type = target_col.constraint.get_type();

		ctx.target = Some(TargetColumn::of_column(None, target_col));

		if let Some(index) =
			columns.schema_ref().fields().iter().position(|field| field.name() == &target_col.name)
		{
			let source_col =
				ColumnView::try_from((columns.column(index), columns.schema_ref().field(index)))?;
			if source_col.get_type() == target_type {
				result_columns.push((
					columns.schema_ref().fields()[index].clone(),
					columns.column(index).clone(),
				));
				continue;
			}
			check_digest_write(&source_col, &target_type, Fragment::internal(&target_col.name))?;
			if let (
				Some(dictionary_id),
				ViewData::DictionaryId {
					..
				},
			) = (target_col.dictionary_id, &source_col.data)
			{
				let mut field_type = from_field(&source_col.field)?;
				field_type.dictionary_id = Some(dictionary_id);
				let field: FieldRef = Arc::new(to_field(&target_col.name, &field_type));
				result_columns.push((field, source_col.array().slice(0, source_col.len())));
				continue;
			}
			let casted = cast_column_data(
				&ctx,
				&source_col,
				target_type.clone(),
				Fragment::internal(&target_col.name),
			)?;
			result_columns.push(casted);
		} else {
			result_columns.push(none_typed(&target_col.name, target_type, row_count))
		}
	}

	with_system_columns_of(result_columns, columns)
}

pub fn shape_field_columns(columns: &RecordBatch, shape: &RowShape) -> Vec<usize> {
	shape.field_names()
		.map(|field_name| {
			columns.schema_ref()
				.fields()
				.iter()
				.position(|field| field.name() == field_name)
				.unwrap_or_else(|| panic!("Column '{}' not found in the batch", field_name))
		})
		.collect()
}

pub fn stored_created_at<T: FlowGet + ?Sized>(
	txn: &mut T,
	rows: &[(EncodedKey, Option<EncodedKey>)],
) -> Result<Vec<Option<DateTime>>, ValueError> {
	if rows.is_empty() {
		return Ok(Vec::new());
	}
	let mut reads = Vec::with_capacity(rows.len() * 2);
	for (post, pre) in rows {
		reads.push(post.clone());
		if let Some(pre) = pre {
			reads.push(pre.clone());
		}
	}
	let mut stored = txn.get(&reads)?.into_iter().map(|row| {
		row.filter(|row| row.len() >= SHAPE_HEADER_SIZE)
			.map(|row| read_created_at(&row))
			.filter(|c| !c.is_epoch())
	});
	Ok(rows.iter()
		.map(|(_, pre)| {
			let post = stored.next().flatten();
			let pre = pre.as_ref().and_then(|_| stored.next().flatten());
			post.or(pre)
		})
		.collect())
}

pub struct SourceRowEncoder<'a> {
	shape: &'a RowShape,
	views: Vec<ColumnView<'a>>,
	row_count: usize,
	created_at: &'a [DateTime],
	updated_at: &'a [DateTime],
	time: &'a [DateTime],
}

impl<'a> SourceRowEncoder<'a> {
	pub fn new(columns: &'a RecordBatch, shape: &'a RowShape, field_columns: &[usize]) -> Result<Self, ValueError> {
		let views = field_columns
			.iter()
			.map(|&index| ColumnView::try_from((columns.column(index), columns.schema_ref().field(index))))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			shape,
			views,
			row_count: columns.num_rows(),
			created_at: created_at(columns)?,
			updated_at: updated_at(columns)?,
			time: time(columns)?,
		})
	}

	pub fn with_created_at(self, created_at: &'a [DateTime]) -> Self {
		Self {
			created_at,
			..self
		}
	}

	pub fn encode_all(&self) -> Result<Vec<EncodedBytes>, ValueError> {
		match self.shape.family() {
			RowFamily::Table => {
				self.stamp_rows((0..self.row_count).map(|_| self.shape.allocate_table()).collect())
			}
			RowFamily::Series => {
				self.stamp_rows((0..self.row_count).map(|_| self.shape.allocate_series()).collect())
			}
			RowFamily::RingBuffer => {
				self.stamp_rows((0..self.row_count).map(|_| self.shape.allocate_ringbuffer()).collect())
			}
			RowFamily::Queue => {
				self.stamp_rows((0..self.row_count).map(|_| self.shape.allocate_queue()).collect())
			}
			other => Err(ValueError::from(FlowSinkError::NotASourceFamily {
				family: format!("{:?}", other),
			})),
		}
	}

	fn stamp_rows<B: SourceRowBuilder>(&self, mut rows: Vec<B>) -> Result<Vec<EncodedBytes>, ValueError> {
		self.shape.write_columns(&mut rows, &self.views)?;

		rows.into_iter()
			.enumerate()
			.map(|(row_idx, mut encoded)| {
				let created_at = self.created_at.get(row_idx).copied().ok_or_else(|| {
					ValueError::from(FlowSinkError::MissingSystemColumn {
						column: "created_at",
						row_idx,
					})
				})?;
				let updated_at = self.updated_at.get(row_idx).copied().ok_or_else(|| {
					ValueError::from(FlowSinkError::MissingSystemColumn {
						column: "updated_at",
						row_idx,
					})
				})?;
				encoded.set_timestamps(created_at, updated_at);
				if let Some(time) = self.time.get(row_idx).copied() {
					encoded.set_time(time);
				}

				Ok(encoded.freeze_bytes())
			})
			.collect()
	}
}

#[cfg(test)]
mod tests;
