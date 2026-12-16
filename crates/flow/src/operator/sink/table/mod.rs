// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, RowShape},
};
use reifydb_core::{
	interface::{
		catalog::{
			column::Column,
			flow::OperatorId,
			object::ObjectId,
			storage::StorageId,
			view::{View, ViewSortKey},
		},
		change::{Change, Diff},
	},
	partition::layout::PartitionLayout,
	row::row_shape_from_columns,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::{
		RowWrites, SinkPlan,
		partition::{forget_partition, partition_rows, resolve_partitions_flow},
		table::dictionary::{KnownIds, column_dictionaries, encode_dictionary_columns},
	},
	txn::{Emit, FlowBatch, FlowGet, FlowStorageTransaction, Intern, Resolve},
	writer::table::TableRowAddress,
};

mod created_at;
mod delete;
pub mod dictionary;
mod insert;
mod update;

pub struct TableSink {
	operator: OperatorId,
	view: View,
	object: String,
	storage: StorageId,
	shape: RowShape,
	sort: Vec<ViewSortKey>,
	partition_layout: PartitionLayout,
	verified_partitions: HashSet<Partition>,
	known_ids: KnownIds,
	plan: Option<SinkPlan>,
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
		let partition_layout = PartitionLayout::of(view.columns(), view.partition_by());
		Self {
			operator,
			view,
			object,
			storage,
			shape,
			sort,
			partition_layout,
			verified_partitions: HashSet::new(),
			known_ids: KnownIds::default(),
			plan: None,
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
		!self.partition_layout.indices().is_empty()
	}

	#[inline]
	fn row_address(&self, partition: Option<Partition>, row: RowNumber) -> TableRowAddress {
		TableRowAddress {
			storage: self.storage,
			partition,
			row,
		}
	}

	fn resolved_partitions<T: FlowGet + FlowBatch + Resolve>(
		&mut self,
		txn: &mut T,
		source: &[Vec<Value>],
	) -> Result<Option<Vec<Partition>>, ValueError> {
		if !self.is_partitioned() {
			return Ok(None);
		}
		let partitions = partition_rows(txn, &self.partition_layout, source)?;
		resolve_partitions_flow(
			txn,
			ObjectId::from(self.storage),
			&partitions.distinct,
			&mut self.verified_partitions,
		)?;
		Ok(Some(partitions.rows))
	}
}

pub fn dictionary_encode_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, true, known)
}

pub fn dictionary_lookup_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, false, known)
}

pub fn dictionary_lookup_partition_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	partition_indices: &[usize],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let mut dict_columns = column_dictionaries(txn, columns)?;
	dict_columns.retain(|(pos, _)| partition_indices.contains(pos));
	encode_dictionary_columns(txn, columns, values, dict_columns, false, known)
}
