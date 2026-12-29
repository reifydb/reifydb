// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice::from_ref, sync::Arc};

use reifydb_codec::row::{
	envelope::EnvelopeBuilder,
	layout::RowLayout,
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField, number::OperatorShapeNumber},
	view::{Row, RowSlot},
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::source::{decoded_type, dictionary_column},
};
use reifydb_model::{internal_err, key::operator::state::group::GroupId};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, partition::Partition, row_number::RowNumber,
		system_columns::SystemColumn, value_type::field::FieldType,
	},
};
use smallvec::SmallVec;
use tracing::instrument;

use crate::operator::{
	host::HostContext,
	join::{rows::SideRows, state::JoinSide, store::Store, strategy::hash::decode::refuse_partial_stamps},
	take::{stored_constraint, stored_type, stored_value, system_slot},
};

pub(crate) mod decode;
pub(crate) mod emit;

pub(crate) fn build_shape(host: &mut dyn HostContext, rows: &SideRows) -> Result<RowShape, ValueError> {
	let mut fields: Vec<RowShapeField> = Vec::new();
	for column in rows.layout().user_columns() {
		let constraint = match dictionary_column(&column.field_type) {
			Some(id) => {
				let dictionary = host.dictionary(id)?.ok_or_else(|| {
					ValueError::from(FlowSinkError::DictionaryNotFound {
						dictionary_id: format!("{:?}", id),
						column: column.name.clone(),
					})
				})?;
				TypeConstraint::dictionary(id, dictionary.id_type, decoded_type(column)?.spec().clone())
					.optional_if(column.field_type.optional)
			}
			None => stored_constraint(&stored_type(column, rows.rows())?),
		};
		fields.push(RowShapeField::new(column.name.clone(), constraint));
	}
	Ok(RowShape::new(RowFamily::Pod, fields))
}

pub(crate) struct JoinRows {
	rows: SideRows,
	side: JoinSide,
	encoded: Option<EncodedRows>,
	held: HashMap<RowNumber, bool>,
}

impl JoinRows {
	pub(crate) fn new(rows: &SideRows, side: JoinSide) -> Self {
		Self {
			rows: rows.clone(),
			side,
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
				let shape = build_shape(host, &self.rows)?;
				let number = store.shape_number(host, &shape)?;
				let numbers = self.rows.row_numbers()?.to_vec();
				let rows = encode_rows(&shape, number, &self.rows, self.side)?;
				EncodedRows {
					numbers,
					rows,
				}
			}
		};
		Ok(self.encoded.insert(encoded))
	}

	pub(crate) fn stored_right_columns(&self, indices: &[usize]) -> Result<SideRows, ValueError> {
		let taken = self.rows.take(indices);
		let times = taken.times();
		let numbers = taken.row_numbers()?;
		let user: Vec<_> = taken.layout().user_columns().cloned().collect();
		let layout = RowLayout::overlay(
			user.iter().map(|column| (column.name.clone(), column.field_type.clone())).chain([
				(
					SystemColumn::RowNumbers.name().to_string(),
					FieldType::from(SystemColumn::RowNumbers.ty()),
				),
				(SystemColumn::Time.name().to_string(), FieldType::from(SystemColumn::Time.ty())),
			]),
		)?;
		let rows: Arc<[Row]> = taken
			.rows()
			.iter()
			.enumerate()
			.map(|(at, row)| {
				let Some(time) = times.get(at).copied().flatten() else {
					return internal_err!("a join row reached the store without #time");
				};
				let values: SmallVec<_> = user
					.iter()
					.map(|column| row.value(column.slot))
					.chain([Value::Uint64(numbers[at].value()), Value::DateTime(time)])
					.collect();
				Ok(Row::new(SmallVec::new(), values))
			})
			.collect::<Result<_, ValueError>>()?;
		SideRows::new(&layout, rows)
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
	number: OperatorShapeNumber,
	rows: &SideRows,
	side: JoinSide,
) -> Result<Vec<EncodedPodRow>, ValueError> {
	let slots: Vec<_> = rows.layout().user_columns().map(|column| column.slot).collect();
	let stamps = Stamps::of(rows, side)?;
	let base = EnvelopeBuilder::new().shape_number(number);
	rows.rows()
		.iter()
		.map(|row| {
			let values: Vec<Value> = slots.iter().map(|slot| stored_value(row.value(*slot))).collect();
			let mut body = shape.allocate_pod();
			shape.set_values(&mut body, &values)?;
			Ok(stamps.stamp(base.clone(), row)?.build(body.freeze().as_slice()))
		})
		.collect()
}

enum Stamps {
	Left {
		time: Option<RowSlot>,
		commit_version: Option<RowSlot>,
		partition: Option<RowSlot>,
	},
	Right {
		time: Option<RowSlot>,
	},
}

impl Stamps {
	fn of(rows: &SideRows, side: JoinSide) -> Result<Self, ValueError> {
		let layout = rows.layout();
		Ok(match side {
			JoinSide::Left => {
				for column in
					[SystemColumn::Time, SystemColumn::CommitVersion, SystemColumn::Partitions]
				{
					refuse_partial_stamps(rows, column)?;
				}
				Stamps::Left {
					time: system_slot(layout, SystemColumn::Time),
					commit_version: system_slot(layout, SystemColumn::CommitVersion),
					partition: system_slot(layout, SystemColumn::Partitions),
				}
			}
			JoinSide::Right => Stamps::Right {
				time: system_slot(layout, SystemColumn::Time),
			},
		})
	}

	fn stamp(&self, mut envelope: EnvelopeBuilder, row: &Row) -> Result<EnvelopeBuilder, ValueError> {
		match self {
			Stamps::Left {
				time,
				commit_version,
				partition,
			} => {
				if let Some(time) = datetime_at(row, *time)? {
					envelope = envelope.time(time);
				}
				if let Some(slot) = commit_version {
					match row.value(*slot) {
						Value::Uint64(commit_version) => {
							envelope = envelope.commit_version(commit_version)
						}
						Value::None {
							..
						} => {}
						other => {
							return internal_err!(
								"a commit version stamp holds {}",
								other.get_type()
							);
						}
					}
				}
				if let Some(slot) = partition {
					match row.value(*slot) {
						Value::Blob(partition) => {
							envelope = envelope.partition(Partition::from_encoded(
								partition.as_bytes(),
							))
						}
						Value::None {
							..
						} => {}
						other => {
							return internal_err!(
								"a partition stamp holds {}",
								other.get_type()
							);
						}
					}
				}
				Ok(envelope)
			}
			Stamps::Right {
				time,
			} => Ok(match datetime_at(row, *time)? {
				Some(time) => envelope.time(time),
				None => return internal_err!("a join row reached the store without #time"),
			}),
		}
	}
}

fn datetime_at(row: &Row, slot: Option<RowSlot>) -> Result<Option<DateTime>, ValueError> {
	match slot.map(|slot| row.value(slot)) {
		None
		| Some(Value::None {
			..
		}) => Ok(None),
		Some(Value::DateTime(at)) => Ok(Some(at)),
		Some(other) => internal_err!("a time stamp holds {}", other.get_type()),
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
