// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, read_created_at},
		layout::RowLayout,
		shape::{RowFamily, RowShape},
		view::Row,
	},
};
use reifydb_core::{
	interface::{
		catalog::{
			column::{Column, view_layout},
			flow::OperatorId,
			object::ObjectId,
			storage::StorageId,
			view::{View, ViewSortKey},
		},
		change::{Change, Diff},
	},
	internal_err,
	partition::{partition_col_indices, partition_types},
	row::row_shape_from_columns,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	value::{
		Value, datetime::DateTime, partition::Partition, row_number::RowNumber, system_columns::SystemColumn,
		value_type::ValueType,
	},
};
use tracing::instrument;

use crate::{
	error::FlowSinkError,
	operator::sink::{
		RowWrite, RowWrites, encode_rows,
		partition::{forget_partition, partition_rows, resolve_partitions_flow},
		sink_rows, stored_created_at,
		table::{
			created_at::{cached_created_at, remember_created_at},
			dictionary::{column_dictionaries, encode_dictionary_columns, value_sort_runs},
		},
	},
	txn::{Emit, FlowBatch, FlowGet, FlowStorageTransaction, Intern},
	writer::table::{FlowTableWriter, TableRowAddress},
};

mod created_at;
pub mod dictionary;

const CREATED_AT_CACHE_CAPACITY: usize = 16_384;

pub struct TableSink {
	operator: OperatorId,
	view: View,
	object: String,
	storage: StorageId,
	shape: RowShape,
	sort: Vec<ViewSortKey>,
	partition_indices: Vec<usize>,
	partition_types: Vec<ValueType>,
	verified_partitions: HashSet<Partition>,
	created_at: HashMap<RowNumber, DateTime>,
	tracks_rows: bool,
	runtime_context: RuntimeContext,
	input_layout: Option<RowLayout>,
}

impl TableSink {
	pub fn new(operator: OperatorId, view: View, object: String, runtime_context: RuntimeContext) -> Self {
		let storage = view.storage_id();
		let shape = row_shape_from_columns(RowFamily::Table, view.columns());
		let sort = view.sort().to_vec();
		let partition_indices = partition_col_indices(view.columns(), view.partition_by());
		let partition_types = partition_types(view.columns(), view.partition_by());
		Self {
			operator,
			view,
			object,
			storage,
			shape,
			sort,
			partition_indices,
			partition_types,
			verified_partitions: HashSet::new(),
			created_at: HashMap::new(),
			tracks_rows: false,
			runtime_context,
			input_layout: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn input_layout(&self) -> Option<&RowLayout> {
		self.input_layout.as_ref()
	}

	pub fn tracking_rows(mut self) -> Self {
		self.tracks_rows = true;
		self
	}

	pub fn view(&self) -> &View {
		&self.view
	}

	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn forget_partition<T: FlowBatch + ?Sized>(
		&mut self,
		txn: &mut T,
		partition: Partition,
	) -> Result<(), ValueError> {
		forget_partition(txn, ObjectId::from(self.storage), partition, &mut self.verified_partitions)
	}

	pub fn forget_rows(&mut self, rows: &[RowNumber]) {
		for row in rows {
			self.created_at.remove(row);
		}
	}

	pub fn apply<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		change: Change,
	) -> Result<RowWrites, ValueError> {
		let mut writes = RowWrites::default();
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.apply_insert(txn, layout, post, &mut writes)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_update(txn, layout, pre, post, &mut writes)?,
				Diff::Remove {
					pre,
					..
				} => self.apply_remove(txn, layout, pre)?,
			}
		}
		Ok(writes)
	}

	#[inline]
	fn is_partitioned(&self) -> bool {
		!self.partition_indices.is_empty()
	}

	#[inline]
	fn row_address(&self, partition: Option<Partition>, row: RowNumber) -> TableRowAddress {
		TableRowAddress {
			storage: self.storage,
			partition,
			row,
		}
	}

	fn resolved_partitions<T: FlowGet + FlowBatch>(
		&mut self,
		txn: &mut T,
		source: &[Vec<Value>],
	) -> Result<Option<Vec<Partition>>, ValueError> {
		if !self.is_partitioned() {
			return Ok(None);
		}
		let partitions = partition_rows(&self.partition_indices, &self.partition_types, source)?;
		resolve_partitions_flow(
			txn,
			ObjectId::from(self.storage),
			&partitions.distinct,
			&mut self.verified_partitions,
		)?;
		Ok(Some(partitions.rows))
	}

	#[inline]
	#[instrument(name = "flow::operator::sink::view::insert", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_insert<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if post.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(&self.object, layout, post, self.view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_encode_view_columns(txn, self.view.columns(), &rows.values)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut encoded_bytes_list: Vec<EncodedBytes> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows.values)?.into_iter();
		let encoded = encode_rows(&self.shape, self.view.columns(), source, &rows, None)?;
		let partitions = self.resolved_partitions(txn, source)?;

		for ((row_idx, &row_number), encoded) in row_numbers.iter().enumerate().take(row_count).zip(encoded) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition.clone(), row_number).encoded(runs.next());
			if self.tracks_rows {
				writes.changes.push(RowWrite::of(partition, row_number, key.clone(), &encoded, None));
			}
			remember_created_at(&mut self.created_at, row_number, read_created_at(&encoded));
			keys.push(key);
			encoded_bytes_list.push(encoded);
		}

		FlowTableWriter::new(txn).insert(keys, encoded_bytes_list)?;

		let rows = rows.with_values(dict_encoded);
		txn.emit(self.view.id(), Diff::insert(rows.emitted(self.view.columns(), &view_layout(&self.view)?)))
	}

	#[inline]
	#[instrument(name = "flow::operator::sink::view::update", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_update<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if pre.is_empty() && post.is_empty() {
			return Ok(());
		}
		let rows_pre = sink_rows(&self.object, layout, pre, self.view.columns(), &self.runtime_context)?;
		let rows_post = sink_rows(&self.object, layout, post, self.view.columns(), &self.runtime_context)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				self.view.columns(),
				&self.partition_indices,
				&rows_pre.values,
			)?
		} else {
			None
		};
		let dict_post = dictionary_encode_view_columns(txn, self.view.columns(), &rows_post.values)?;
		let source_pre = dict_pre.as_deref().unwrap_or(&rows_pre.values);
		let source_post = dict_post.as_deref().unwrap_or(&rows_post.values);
		let row_count = source_post.len();
		let (pre_row_numbers, post_row_numbers) = (rows_pre.row_numbers()?, rows_post.row_numbers()?);
		let mut pre_runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows_pre.values)?.into_iter();
		let mut post_runs =
			value_sort_runs(txn, &self.sort, self.view.columns(), &rows_post.values)?.into_iter();
		let partitions = if self.is_partitioned() {
			let pre = partition_rows(&self.partition_indices, &self.partition_types, source_pre)?;
			let post = partition_rows(&self.partition_indices, &self.partition_types, source_post)?;
			resolve_partitions_flow(
				txn,
				ObjectId::from(self.storage),
				&post.distinct,
				&mut self.verified_partitions,
			)?;
			Some((pre.rows, post.rows))
		} else {
			None
		};
		let mut keys: Vec<(EncodedKey, EncodedKey)> = Vec::with_capacity(row_count);
		for row_idx in 0..row_count {
			let (pre_row_number, post_row_number) = (pre_row_numbers[row_idx], post_row_numbers[row_idx]);
			let (pre_partition, post_partition) = match &partitions {
				Some((pre, post)) => (Some(pre[row_idx].clone()), Some(post[row_idx].clone())),
				None => (None, None),
			};
			keys.push((
				self.row_address(pre_partition, pre_row_number).encoded(pre_runs.next()),
				self.row_address(post_partition, post_row_number).encoded(post_runs.next()),
			));
		}

		let may_clear = self.created_at.len() + row_count >= CREATED_AT_CACHE_CAPACITY;
		let mut reads: Vec<(EncodedKey, Option<EncodedKey>)> = Vec::new();
		let mut read_slots: Vec<Option<usize>> = Vec::with_capacity(row_count);
		for (row_idx, (pre_key, post_key)) in keys.iter().enumerate() {
			if !may_clear && cached_created_at(&self.created_at, post_row_numbers[row_idx]).is_some() {
				read_slots.push(None);
				continue;
			}
			read_slots.push(Some(reads.len()));
			let pre = (pre_key.as_slice() != post_key.as_slice()).then(|| pre_key.clone());
			reads.push((post_key.clone(), pre));
		}
		let stored = stored_created_at(txn, &reads)?;

		let mut created: Vec<DateTime> = Vec::with_capacity(row_count);
		let mut present: Vec<bool> = Vec::with_capacity(row_count);
		for row_idx in 0..row_count {
			let post_row_number = post_row_numbers[row_idx];
			let prior = match cached_created_at(&self.created_at, post_row_number) {
				Some(cached) => Some(cached),
				None => {
					let Some(slot) = read_slots[row_idx] else {
						return internal_err!(
							"view row {} lost its cached created_at without a stored read",
							post_row_number.0
						);
					};
					stored[slot]
				}
			};
			present.push(prior.is_some());
			let Some(stamp) = prior.or_else(|| rows_post.datetime(row_idx, SystemColumn::CreatedAt)) else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "created_at",
					row_idx,
				}));
			};
			remember_created_at(&mut self.created_at, post_row_number, stamp);
			created.push(stamp);
		}
		for (pre_row_number, post_row_number) in pre_row_numbers.iter().zip(&post_row_numbers) {
			if pre_row_number != post_row_number {
				self.created_at.remove(pre_row_number);
			}
		}

		let encoded = encode_rows(&self.shape, self.view.columns(), source_post, &rows_post, Some(&created))?;
		if self.tracks_rows {
			let post_partitions = partitions.as_ref().map(|(_, post)| post);
			for (row_idx, ((pre_key, post_key), row)) in keys.iter().zip(&encoded).enumerate() {
				let partition = post_partitions.map(|rows| rows[row_idx].clone());
				let previous = (present[row_idx] && pre_key == post_key)
					.then(|| rows_pre.datetime(row_idx, SystemColumn::Time))
					.flatten();
				writes.changes.push(RowWrite::of(
					partition,
					post_row_numbers[row_idx],
					post_key.clone(),
					row,
					previous,
				));
			}
		}
		FlowTableWriter::new(txn).update(keys
			.into_iter()
			.zip(encoded)
			.map(|((pre, post), row)| (pre, post, row))
			.collect())?;

		let ids_pre = dictionary_lookup_view_columns(txn, self.view.columns(), &rows_pre.values)?;
		let mut rows_pre = rows_pre.with_values(ids_pre);
		let mut rows_post = rows_post.with_values(dict_post);
		rows_pre.set_created_at(&created);
		rows_post.set_created_at(&created);
		let emit = view_layout(&self.view)?;
		txn.emit(
			self.view.id(),
			Diff::update(
				rows_pre.emitted(self.view.columns(), &emit),
				rows_post.emitted(self.view.columns(), &emit),
			),
		)
	}

	#[inline]
	#[instrument(name = "flow::operator::sink::view::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	fn apply_remove<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		pre: &[Row],
	) -> Result<(), ValueError> {
		if pre.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(&self.object, layout, pre, self.view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_lookup_view_columns(txn, self.view.columns(), &rows.values)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows.values)?.into_iter();
		let partitions = if self.is_partitioned() {
			Some(partition_rows(&self.partition_indices, &self.partition_types, source)?.rows)
		} else {
			None
		};
		let mut cached: Vec<Option<DateTime>> = Vec::with_capacity(row_count);
		let mut reads: Vec<(EncodedKey, Option<EncodedKey>)> = Vec::new();
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition, row_number).encoded(runs.next());
			let hit = cached_created_at(&self.created_at, row_number);
			self.created_at.remove(&row_number);
			if hit.is_none() {
				reads.push((key.clone(), None));
			}
			cached.push(hit);
			keys.push(key);
		}
		let mut stored = stored_created_at(txn, &reads)?.into_iter();

		let mut created: Vec<DateTime> = Vec::with_capacity(row_count);
		for (row_idx, hit) in cached.into_iter().enumerate() {
			let prior = match hit {
				Some(hit) => Some(hit),
				None => stored.next().flatten(),
			};
			let Some(stamp) = prior.or_else(|| rows.datetime(row_idx, SystemColumn::CreatedAt)) else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "created_at",
					row_idx,
				}));
			};
			created.push(stamp);
		}

		FlowTableWriter::new(txn).delete(keys)?;

		let mut rows = rows.with_values(dict_encoded);
		rows.set_created_at(&created);
		txn.emit(self.view.id(), Diff::remove(rows.emitted(self.view.columns(), &view_layout(&self.view)?)))
	}
}

pub fn dictionary_encode_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, true)
}

pub fn dictionary_lookup_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, false)
}

pub fn dictionary_lookup_partition_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	partition_indices: &[usize],
	values: &[Vec<Value>],
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let mut dict_columns = column_dictionaries(txn, columns)?;
	dict_columns.retain(|(pos, _)| partition_indices.contains(pos));
	encode_dictionary_columns(txn, columns, values, dict_columns, false)
}
