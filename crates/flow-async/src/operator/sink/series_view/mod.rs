// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, RowShape},
};
use reifydb_core::{
	interface::{
		catalog::{
			flow::OperatorId, partition::PartitionColumn, series::SeriesKey, storage::StorageId, view::View,
		},
		change::{Change, Diff},
		flow::OperatorCapability,
		resolved::view::ResolvedView,
	},
	partition::layout::PartitionLayout,
	row::row_shape_from_columns,
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::sink::{
		RowWrites, SinkPlan, SinkRows,
		partition::{forget_partition, partition_rows, resolve_partitions_flow},
		table::dictionary::KnownIds,
	},
	writer::series::SeriesRowAddress,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, partition::Partition, system_columns::SystemColumn},
};

use super::{DurableSink, decoded_input, row_ttl::RowTtl};
use crate::{operator::OperatorOutput, timer::Timer, transaction::deferred::DeferredTransaction};

mod delete;
mod insert;
mod update;

pub struct SinkSeriesViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	shape: RowShape,
	storage: StorageId,
	key: SeriesKey,
	partition_layout: PartitionLayout,
	verified_partitions: HashSet<Partition>,
	known_ids: KnownIds,
	plan: Option<SinkPlan>,
	row_ttl: Option<RowTtl>,
	runtime_context: RuntimeContext,
	input_layout: Option<RowLayout>,
}

impl SinkSeriesViewOperator {
	pub fn new(
		operator: OperatorId,
		view: ResolvedView,
		key: SeriesKey,
		partition_by: Vec<PartitionColumn>,
		runtime_context: RuntimeContext,
	) -> Self {
		let partition_layout = PartitionLayout::of(view.def().columns(), &partition_by);
		let storage = view.def().storage_id();
		let shape = row_shape_from_columns(RowFamily::Series, view.def().columns());
		Self {
			operator,
			view,
			shape,
			storage,
			key,
			partition_layout,
			verified_partitions: HashSet::new(),
			known_ids: KnownIds::default(),
			plan: None,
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
		!self.partition_layout.indices().is_empty()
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
		let partitions = partition_rows(txn, &self.partition_layout, source)?;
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
		if let Some(row_ttl) = &mut self.row_ttl {
			row_ttl.track(txn, writes)?;
		}

		Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at))
	}

	fn on_timer(
		&mut self,
		txn: &mut DeferredTransaction,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		let Some(row_ttl) = &mut self.row_ttl else {
			return Ok(None);
		};
		let outcome = row_ttl.on_timer(txn, &timer)?;
		if let Some(partition) = outcome.emptied {
			forget_partition(txn, self.storage.into(), partition, &mut self.verified_partitions)?;
		}
		Ok(outcome.output)
	}
}

#[cfg(test)]
mod tests;
