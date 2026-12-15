// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		layout::RowLayout,
		shape::{RowFamily, RowShape},
		view::Row,
	},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, flow::OperatorId, series::SeriesKey, storage::StorageId, view::View},
		change::{Change, Diff},
		flow::OperatorCapability,
		resolved::view::ResolvedView,
	},
	partition::{partition_col_indices, partition_types},
	row::row_shape_from_columns,
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::sink::{
		RowWrite, RowWrites, SinkRows, encode_rows,
		partition::{forget_partition, partition_rows, resolve_partitions_flow},
		sink_rows, stored_created_at,
		table::{
			dictionary_encode_view_columns, dictionary_lookup_partition_columns,
			dictionary_lookup_view_columns,
		},
	},
	txn::Emit,
	writer::series::{FlowSeriesWriter, SeriesRowAddress},
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, datetime::DateTime, partition::Partition, system_columns::SystemColumn, value_type::ValueType},
};
use tracing::instrument;

use super::{DurableSink, decoded_input, row_ttl::RowTtl};
use crate::{operator::OperatorOutput, timer::Timer, transaction::deferred::DeferredTransaction};

pub struct SinkSeriesViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	shape: RowShape,
	storage: StorageId,
	key: SeriesKey,
	partition_indices: Vec<usize>,
	partition_types: Vec<ValueType>,
	verified_partitions: HashSet<Partition>,
	row_ttl: Option<RowTtl>,
	runtime_context: RuntimeContext,
	input_layout: Option<RowLayout>,
}

impl SinkSeriesViewOperator {
	pub fn new(
		operator: OperatorId,
		view: ResolvedView,
		key: SeriesKey,
		partition_by: Vec<String>,
		runtime_context: RuntimeContext,
	) -> Self {
		let partition_indices = partition_col_indices(view.def().columns(), &partition_by);
		let partition_types = partition_types(view.def().columns(), &partition_by);
		let storage = view.def().storage_id();
		let shape = row_shape_from_columns(RowFamily::Series, view.def().columns());
		Self {
			operator,
			view,
			shape,
			storage,
			key,
			partition_indices,
			partition_types,
			verified_partitions: HashSet::new(),
			row_ttl: None,
			runtime_context,
			input_layout: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn with_row_ttl(mut self, row_ttl: RowTtl) -> Self {
		self.row_ttl = Some(row_ttl);
		self
	}

	#[inline]
	fn is_partitioned(&self) -> bool {
		!self.partition_indices.is_empty()
	}

	#[inline]
	fn row_address(&self, partition: Option<Partition>, key: u64, sequence: u64) -> SeriesRowAddress {
		SeriesRowAddress {
			storage: self.storage,
			partition,
			variant_tag: None,
			key,
			sequence,
		}
	}

	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	fn series_keys(&self, view: &View, layout: &RowLayout, rows: &SinkRows) -> Vec<Option<u64>> {
		let key_column = self.key.column();
		if key_column.is_empty() {
			return (0..rows.len())
				.map(|row_idx| match rows.stamp(row_idx, SystemColumn::Time) {
					Some(Value::DateTime(at)) => self.key.key_to_u64(Value::DateTime(*at)),
					_ => None,
				})
				.collect();
		}
		reifydb_assertions! {
			assert!(
				layout.columns().iter().any(|column| column.name == key_column),
				"the series key column '{key_column}' must reach the sink for every row of \
				 view '{}'; without it every row collapses onto a single key and overwrites \
				 its predecessor",
				view.name()
			);
		}
		match view.columns().iter().position(|column| column.name == key_column) {
			Some(index) => {
				rows.values.iter().map(|values| self.key.key_to_u64(values[index].clone())).collect()
			}
			None => vec![None; rows.len()],
		}
	}

	#[inline]
	fn series_key_at(&self, keys: &[Option<u64>], row_idx: usize) -> Result<u64, ValueError> {
		let key_column = self.key.column();
		keys[row_idx].ok_or_else(|| {
			ValueError::from(FlowSinkError::MissingSeriesKey {
				view: self.view.def().name().to_string(),
				column: if key_column.is_empty() {
					SystemColumn::Time.name().to_string()
				} else {
					key_column.to_string()
				},
				row_idx,
			})
		})
	}

	fn checked_series_keys(&self, keys: &[Option<u64>]) -> Result<Vec<u64>, ValueError> {
		(0..keys.len()).map(|row_idx| self.series_key_at(keys, row_idx)).collect()
	}

	fn resolved_partitions(
		&mut self,
		txn: &mut DeferredTransaction,
		object_id: StorageId,
		source: &[Vec<Value>],
	) -> Result<Option<Vec<Partition>>, ValueError> {
		if !self.is_partitioned() {
			return Ok(None);
		}
		let partitions = partition_rows(&self.partition_indices, &self.partition_types, source)?;
		resolve_partitions_flow(txn, object_id.into(), &partitions.distinct, &mut self.verified_partitions)?;
		Ok(Some(partitions.rows))
	}
}

impl DurableSink for SinkSeriesViewOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let (layout, change) = decoded_input(
			txn,
			self.operator,
			self.input_layout.as_ref(),
			change,
			self.view.def().columns(),
		)?;
		let resolved = self.view.clone();
		let view = resolved.def();
		let shape = self.shape.clone();
		let object_id = self.storage;
		let mut writes = RowWrites::default();

		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.apply_series_view_insert(
					txn,
					view,
					&shape,
					object_id,
					&layout,
					post,
					&mut writes,
				)?,
				Diff::Update {
					pre,
					post,
					..
				} => self.apply_series_view_update(
					txn,
					view,
					&shape,
					object_id,
					&layout,
					pre,
					post,
					&mut writes,
				)?,
				Diff::Remove {
					pre,
					..
				} => self.apply_series_view_remove(txn, view, &layout, pre)?,
			}
		}
		if let Some(row_ttl) = &self.row_ttl {
			row_ttl.track(txn, writes)?;
		}

		Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at))
	}

	fn on_timer(
		&mut self,
		txn: &mut DeferredTransaction,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		let Some(row_ttl) = &self.row_ttl else {
			return Ok(None);
		};
		let outcome = row_ttl.on_timer(txn, &timer)?;
		if let Some(partition) = outcome.emptied {
			forget_partition(txn, self.storage.into(), partition, &mut self.verified_partitions)?;
		}
		Ok(outcome.output)
	}
}

impl SinkSeriesViewOperator {
	#[inline]
	#[instrument(name = "flow::operator::sink::series::insert", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_series_view_insert(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		shape: &RowShape,
		object_id: StorageId,
		layout: &RowLayout,
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if post.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded = dictionary_encode_view_columns(txn, view.columns(), &rows.values)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut encoded_bytes_list: Vec<EncodedBytes> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let series_keys = self.series_keys(view, layout, &rows);
		let encoded = encode_rows(shape, view.columns(), source, &rows, None)?;
		let series_keys = self.checked_series_keys(&series_keys)?;
		let partitions = self.resolved_partitions(txn, object_id, source)?;
		for ((row_idx, &row_number), encoded) in row_numbers.iter().enumerate().take(row_count).zip(encoded) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition.clone(), series_keys[row_idx], row_number.0).encoded();
			if self.row_ttl.is_some() {
				writes.changes.push(RowWrite::of(partition, row_number, key.clone(), &encoded, None));
			}
			keys.push(key);
			encoded_bytes_list.push(encoded);
		}
		FlowSeriesWriter::new(txn).append(keys, encoded_bytes_list)?;
		let rows = rows.with_values(dict_encoded);
		txn.emit(view.id(), Diff::insert(rows.emitted(view.columns(), &view_layout(view)?)))?;
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::sink::series::update", level = "trace", skip_all, fields(rows = post.len()))]
	fn apply_series_view_update(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		shape: &RowShape,
		object_id: StorageId,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if pre.is_empty() && post.is_empty() {
			return Ok(());
		}
		let rows_pre = sink_rows(
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let rows_post = sink_rows(
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				view.columns(),
				&self.partition_indices,
				&rows_pre.values,
			)?
		} else {
			None
		};
		let dict_post = dictionary_encode_view_columns(txn, view.columns(), &rows_post.values)?;
		let source_pre = dict_pre.as_deref().unwrap_or(&rows_pre.values);
		let source_post = dict_post.as_deref().unwrap_or(&rows_post.values);
		let row_count = source_post.len();
		let mut pre_keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut post_keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let pre_row_numbers = rows_pre.row_numbers()?;
		let post_row_numbers = rows_post.row_numbers()?;
		let pre_series_keys = self.series_keys(view, layout, &rows_pre);
		let post_series_keys = self.series_keys(view, layout, &rows_post);
		let pre_series_keys = self.checked_series_keys(&pre_series_keys)?;
		let post_series_keys = self.checked_series_keys(&post_series_keys)?;
		let partitions = if self.is_partitioned() {
			let pre = partition_rows(&self.partition_indices, &self.partition_types, source_pre)?;
			let post = partition_rows(&self.partition_indices, &self.partition_types, source_post)?;
			resolve_partitions_flow(txn, object_id.into(), &post.distinct, &mut self.verified_partitions)?;
			Some((pre.rows, post.rows))
		} else {
			None
		};
		for row_idx in 0..row_count {
			let pre_row_number = pre_row_numbers[row_idx];
			let post_row_number = post_row_numbers[row_idx];

			let pre_series_key = pre_series_keys[row_idx];
			let post_series_key = post_series_keys[row_idx];

			let (pre_partition, post_partition) = match &partitions {
				Some((pre, post)) => (Some(pre[row_idx].clone()), Some(post[row_idx].clone())),
				None => (None, None),
			};
			let pre_key = self.row_address(pre_partition, pre_series_key, pre_row_number.0).encoded();
			let post_key = self.row_address(post_partition, post_series_key, post_row_number.0).encoded();
			pre_keys.push(pre_key);
			post_keys.push(post_key);
		}
		let reads: Vec<(EncodedKey, Option<EncodedKey>)> = pre_keys
			.iter()
			.zip(&post_keys)
			.map(|(pre_key, post_key)| (post_key.clone(), (pre_key != post_key).then(|| pre_key.clone())))
			.collect();
		let stored = stored_created_at(txn, &reads)?;
		let present: Vec<bool> = stored.iter().map(Option::is_some).collect();
		let mut created: Vec<DateTime> = Vec::with_capacity(rows_post.len());
		for (row_idx, stored) in stored.into_iter().enumerate() {
			match stored.or_else(|| rows_post.datetime(row_idx, SystemColumn::CreatedAt)) {
				Some(at) => created.push(at),
				None => break,
			}
		}
		let encoded = encode_rows(shape, view.columns(), source_post, &rows_post, Some(&created))?;
		if self.row_ttl.is_some() {
			let post_partitions = partitions.as_ref().map(|(_, post)| post);
			for (row_idx, (post_key, row)) in post_keys.iter().zip(&encoded).enumerate() {
				let partition = post_partitions.map(|rows| rows[row_idx].clone());
				let previous = (present[row_idx] && pre_keys[row_idx] == *post_key)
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
		FlowSeriesWriter::new(txn).update(pre_keys, post_keys, encoded)?;
		let ids_pre = dictionary_lookup_view_columns(txn, view.columns(), &rows_pre.values)?;
		let rows_pre = rows_pre.with_values(ids_pre);
		let rows_post = rows_post.with_values(dict_post);
		let emit = view_layout(view)?;
		txn.emit(
			view.id(),
			Diff::update(rows_pre.emitted(view.columns(), &emit), rows_post.emitted(view.columns(), &emit)),
		)?;
		Ok(())
	}

	#[inline]
	#[instrument(name = "flow::operator::sink::series::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	fn apply_series_view_remove(
		&self,
		txn: &mut DeferredTransaction,
		view: &View,
		layout: &RowLayout,
		pre: &[Row],
	) -> Result<(), ValueError> {
		if pre.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded = dictionary_lookup_view_columns(txn, view.columns(), &rows.values)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = rows.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let series_keys = self.series_keys(view, layout, &rows);
		let partitions = if self.is_partitioned() {
			Some(partition_rows(&self.partition_indices, &self.partition_types, source)?.rows)
		} else {
			None
		};
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			let series_key = self.series_key_at(&series_keys, row_idx)?;
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition, series_key, row_number.0).encoded();
			keys.push(key);
		}
		FlowSeriesWriter::new(txn).delete(keys)?;
		let rows = rows.with_values(dict_encoded);
		txn.emit(view.id(), Diff::remove(rows.emitted(view.columns(), &view_layout(view)?)))?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;
