// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice::from_ref, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use reifydb_codec::row::{
	envelope::EnvelopeBuilder,
	pod::{EncodedPodRow, EncodedPodRowBuilder},
	shape::{RowFamily, RowShape, RowShapeField},
};
use reifydb_core::{
	key::operator::state::group::GroupId,
	value::batch::{batch, select::take_rows},
};
use reifydb_flow::error::FlowSinkError;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		column_view::{ColumnView, ViewData},
		constraint::TypeConstraint,
		container::temporal_array::datetime_array,
		datetime::DateTime,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{SystemColumn, column_view, require_row_numbers, stamp_system_columns, user_columns},
	},
};
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{state::JoinSide, store::Store, strategy::hash::decode::refuse_partial_stamps},
	row_times,
};

pub(crate) mod decode;
pub(crate) mod emit;

pub(crate) fn build_shape(host: &mut dyn HostContext, columns: &RecordBatch) -> Result<RowShape, ValueError> {
	let mut fields: Vec<RowShapeField> = Vec::with_capacity(columns.num_columns());
	for (field, array) in user_columns(columns) {
		let view = ColumnView::try_from((array, field.as_ref()))?;
		let constraint = match &view.data {
			ViewData::DictionaryId {
				dictionary_id: Some(id),
				..
			} => {
				let dictionary = host.dictionary(*id)?.ok_or_else(|| {
					ValueError::from(FlowSinkError::DictionaryNotFound {
						dictionary_id: format!("{:?}", id),
						column: field.name().clone(),
					})
				})?;
				TypeConstraint::dictionary(*id, dictionary.id_type)
			}
			_ => TypeConstraint::unconstrained(view.get_type()),
		};
		fields.push(RowShapeField::new(field.name().clone(), constraint));
	}
	Ok(RowShape::new(RowFamily::Pod, fields))
}

pub(crate) struct JoinRows {
	columns: RecordBatch,
	side: JoinSide,
	batch_time: DateTime,
	encoded: Option<EncodedRows>,
	held: HashMap<RowNumber, bool>,
}

impl JoinRows {
	pub(crate) fn new(columns: &RecordBatch, side: JoinSide, batch_time: DateTime) -> Self {
		Self {
			columns: columns.clone(),
			side,
			batch_time,
			encoded: None,
			held: HashMap::new(),
		}
	}

	pub(crate) fn hold(&mut self, held: HashMap<RowNumber, bool>) {
		self.held = held;
	}

	pub(crate) fn encoded(
		&mut self,
		host: &mut dyn HostContext,
		store: &Store,
	) -> Result<&EncodedRows, ValueError> {
		let encoded = match self.encoded.take() {
			Some(encoded) => encoded,
			None => {
				let shape = build_shape(host, &self.columns)?;
				store.set_row_shape(host, &shape)?;
				let numbers = require_row_numbers(&self.columns)?.to_vec();
				let rows = encode_rows(&shape, &self.columns, self.side, self.batch_time)?;
				EncodedRows {
					numbers,
					rows,
				}
			}
		};
		Ok(self.encoded.insert(encoded))
	}

	pub(crate) fn stored_right_columns(&self, indices: &[usize]) -> Result<RecordBatch, ValueError> {
		let taken = take_rows(&self.columns, indices)?;
		let times = row_times(&taken)?;
		let times: Vec<Option<DateTime>> =
			(0..indices.len()).map(|row| times.get(row).copied().flatten()).collect();
		let instants: ArrayRef = Arc::new(datetime_array(
			times.iter().map(|time| time.unwrap_or(self.batch_time)).collect::<Vec<_>>(),
		));
		let numbers: ArrayRef = Arc::new(UInt64Array::from_iter_values(
			require_row_numbers(&taken)?.iter().map(|number| number.value()),
		));
		let user = user_columns(&taken).map(|(field, array)| (field.clone(), array.clone())).collect();
		stamp_system_columns(
			batch(user)?,
			vec![
				(SystemColumn::RowNumbers, numbers),
				(SystemColumn::CreatedAt, instants.clone()),
				(SystemColumn::UpdatedAt, instants),
			],
		)
	}
}

pub(crate) struct EncodedRows {
	numbers: Vec<RowNumber>,
	rows: Vec<EncodedPodRow>,
}

impl EncodedRows {
	pub(crate) fn row(&self, index: usize) -> &EncodedPodRow {
		&self.rows[index]
	}

	pub(crate) fn number(&self, index: usize) -> RowNumber {
		self.numbers[index]
	}
}

fn encode_rows(
	shape: &RowShape,
	columns: &RecordBatch,
	side: JoinSide,
	batch_time: DateTime,
) -> Result<Vec<EncodedPodRow>, ValueError> {
	let views: Vec<ColumnView> = user_columns(columns)
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect::<Result<_, ValueError>>()?;
	let mut bodies: Vec<EncodedPodRowBuilder> = (0..columns.num_rows()).map(|_| shape.allocate_pod()).collect();
	shape.write_columns(&mut bodies, &views)?;
	let stamps = Stamps::of(columns, side)?;
	let base = EnvelopeBuilder::new().fingerprint(shape.fingerprint());
	bodies.into_iter()
		.enumerate()
		.map(|(row, body)| Ok(stamps.stamp(base, row, batch_time)?.build(body.freeze().as_slice())))
		.collect()
}

enum Stamps<'a> {
	Left {
		created_at: Option<ColumnView<'a>>,
		updated_at: Option<ColumnView<'a>>,
		time: Option<ColumnView<'a>>,
		commit_version: Option<ColumnView<'a>>,
		partition: Option<ColumnView<'a>>,
	},
	Right {
		time: Option<ColumnView<'a>>,
	},
}

impl<'a> Stamps<'a> {
	fn of(columns: &'a RecordBatch, side: JoinSide) -> Result<Self, ValueError> {
		Ok(match side {
			JoinSide::Left => {
				for column in [
					SystemColumn::CreatedAt,
					SystemColumn::UpdatedAt,
					SystemColumn::Time,
					SystemColumn::CommitVersion,
					SystemColumn::Partitions,
				] {
					refuse_partial_stamps(columns, column)?;
				}
				Stamps::Left {
					created_at: column_view(columns, SystemColumn::CreatedAt.name())?,
					updated_at: column_view(columns, SystemColumn::UpdatedAt.name())?,
					time: column_view(columns, SystemColumn::Time.name())?,
					commit_version: column_view(columns, SystemColumn::CommitVersion.name())?,
					partition: column_view(columns, SystemColumn::Partitions.name())?,
				}
			}
			JoinSide::Right => Stamps::Right {
				time: column_view(columns, SystemColumn::Time.name())?,
			},
		})
	}

	fn stamp(
		&self,
		mut envelope: EnvelopeBuilder,
		row: usize,
		batch_time: DateTime,
	) -> Result<EnvelopeBuilder, ValueError> {
		match self {
			Stamps::Left {
				created_at,
				updated_at,
				time,
				commit_version,
				partition,
			} => {
				if let Some(view) = created_at
					&& let Some(created_at) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.created_at(created_at);
				}
				if let Some(view) = updated_at
					&& let Some(updated_at) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.updated_at(updated_at);
				}
				if let Some(view) = time
					&& let Some(time) = view.get_as::<DateTime>(row)?
				{
					envelope = envelope.time(time);
				}
				if let Some(view) = commit_version
					&& let Some(commit_version) = view.get_as::<u64>(row)?
				{
					envelope = envelope.commit_version(commit_version);
				}
				if let Some(view) = partition
					&& let Some(partition) = view.get_as::<u128>(row)?
				{
					envelope = envelope.partition(Partition(partition));
				}
				Ok(envelope)
			}
			Stamps::Right {
				time,
			} => {
				let time = match time {
					Some(view) => view.get_as::<DateTime>(row)?,
					None => None,
				};
				Ok(match time {
					Some(time) => envelope.time(time),
					None => envelope.created_at(batch_time),
				})
			}
		}
	}
}

#[instrument(name = "flow::operator::join::add_state_entry", level = "trace", skip_all)]
pub(crate) fn add_to_state_entry_batch(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
	indices: &[usize],
) -> Result<(), ValueError> {
	if indices.is_empty() {
		return Ok(());
	}
	let encoded = rows.encoded(host, store)?;
	let group = store.group_of(key_hash);
	let batch = indices.iter().map(|&idx| (group, encoded.number(idx), encoded.row(idx).clone())).collect();
	store.write_rows(host, batch)
}

pub(crate) struct EntryUpdate {
	group: GroupId,
}

pub(crate) fn prepare_entry_update(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	rows: &mut JoinRows,
) -> Result<EntryUpdate, ValueError> {
	rows.encoded(host, store)?;
	Ok(EntryUpdate {
		group: store.group_of(key_hash),
	})
}

pub(crate) fn update_row_in_entry(
	host: &mut dyn HostContext,
	store: &Store,
	prepared: &EntryUpdate,
	pre_row_number: RowNumber,
	rows: &mut JoinRows,
	row_idx: usize,
) -> Result<bool, ValueError> {
	let encoded = rows.encoded(host, store)?;
	let row = encoded.row(row_idx).clone();
	let post_row_number = encoded.number(row_idx);
	let held = match rows.held.remove(&pre_row_number) {
		Some(held) => held,
		None => store.get_row_in(host, prepared.group, pre_row_number)?.is_some(),
	};
	if !held {
		return Ok(false);
	}
	if pre_row_number != post_row_number {
		store.remove_row_in(host, prepared.group, from_ref(&pre_row_number))?;
	}
	store.write_rows(host, vec![(prepared.group, post_row_number, row)])?;
	Ok(true)
}

pub(crate) fn update_single_row_in_entry(
	host: &mut dyn HostContext,
	store: &Store,
	key_hash: &Hash128,
	pre_row_number: RowNumber,
	rows: &mut JoinRows,
	row_idx: usize,
) -> Result<bool, ValueError> {
	let prepared = EntryUpdate {
		group: store.group_of(key_hash),
	};
	update_row_in_entry(host, store, &prepared, pre_row_number, rows, row_idx)
}

pub(crate) fn is_first_right_row(
	host: &mut dyn HostContext,
	right_store: &Store,
	key_hash: &Hash128,
) -> Result<bool, ValueError> {
	Ok(!right_store.contains_key(host, key_hash)?)
}

#[cfg(test)]
mod tests;
