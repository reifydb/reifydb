// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, slice};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::{bytes::EncodedBytes, queue::EncodedQueueRow, shape::RowShape};
use reifydb_core::{
	actors::pending::PendingQueueItem,
	interface::{
		catalog::{
			column::Column,
			flow::OperatorId,
			queue::Queue,
			storage::StorageId,
			view::{QueueView, View},
		},
		change::{Change, Diff},
		flow::OperatorCapability,
		resolved::view::ResolvedView,
	},
	key::operator::{
		keyspace::ringbuffer::{RingbufferNextRow, RingbufferNextRowKey},
		state::{GroupStateKey, group::GroupId},
	},
	partition::{ordered_by_index, partition_by_indices, placement_of},
	state::typed::typed_key,
	value::column::factory,
};
use reifydb_flow::{
	operator::{
		sink::{
			SourceRowEncoder, coerce_columns,
			partition::{partition_batch, resolve_partitions_flow},
			shape_field_columns,
			table::dictionary_encode_view_columns,
		},
		source::decode_change_keeping,
		with_system_columns_of,
	},
	txn::Emit,
	writer::queue::QueueWriter,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, row_number::RowNumber, system_columns::user_columns},
};
use tracing::instrument;

use super::{
	DurableSink,
	ringbuffer_view::codec::{decode_u64, encode_u64},
};
use crate::transaction::{deferred::DeferredTransaction, state::StateExtension};

const NEXT_ROW_STATE: &str = "QueueViewNextRow";

pub struct SinkQueueViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	queue: Queue,
	shape: RowShape,
	storage: StorageId,
	user_columns: Vec<Column>,
	partition_indices: Vec<usize>,
	ordered_by: Option<usize>,
	verified_partitions: HashMap<Partition, Vec<Value>>,
	runtime_context: RuntimeContext,
}

impl SinkQueueViewOperator {
	pub fn new(
		operator: OperatorId,
		view: ResolvedView,
		queue: Queue,
		shape: RowShape,
		runtime_context: RuntimeContext,
	) -> Result<Self, ValueError> {
		let user_columns =
			view.def().columns().iter().filter(|c| c.name != QueueView::CHANGE_COLUMN).cloned().collect();
		Ok(Self {
			operator,
			storage: view.def().storage_id(),
			view,
			partition_indices: partition_by_indices(&queue),
			ordered_by: ordered_by_index(&queue)?,
			queue,
			shape,
			user_columns,
			verified_partitions: HashMap::new(),
			runtime_context,
		})
	}

	fn next_row_key(&self) -> GroupStateKey {
		typed_key::<RingbufferNextRow>(GroupId::ROOT, &RingbufferNextRowKey {})
	}

	fn reserve_rows(&self, txn: &mut DeferredTransaction, count: u64) -> Result<u64, ValueError> {
		let key = self.next_row_key();
		let base = match txn.state_get(self.operator, slice::from_ref(&key))?.pop().flatten() {
			Some(row) => decode_u64(&row, NEXT_ROW_STATE)?,
			None => 1,
		};
		txn.state_set(self.operator, vec![(key, encode_u64(base + count, NEXT_ROW_STATE)?)])?;
		Ok(base)
	}

	fn with_change(&self, columns: &RecordBatch, change: &str) -> Result<RecordBatch, ValueError> {
		let mut user: Vec<(FieldRef, ArrayRef)> =
			user_columns(columns).map(|(field, array)| (field.clone(), array.clone())).collect();
		user.push(factory::utf8_repeated(QueueView::CHANGE_COLUMN, change, columns.num_rows()));
		with_system_columns_of(user, columns)
	}

	#[instrument(name = "flow::operator::sink::queue::enqueue", level = "trace", skip_all, fields(rows = rows.num_rows()))]
	fn enqueue(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		rows: &RecordBatch,
		change: &str,
	) -> Result<(), ValueError> {
		if rows.num_rows() == 0 {
			return Ok(());
		}
		let coerced = coerce_columns(rows, &self.user_columns, &self.runtime_context)?;
		let items = self.with_change(&coerced, change)?;
		let dict_encoded = dictionary_encode_view_columns(txn, view, &items)?;
		let source = dict_encoded.as_ref().unwrap_or(&items);
		let field_columns = shape_field_columns(source, &self.shape);
		let encoded = SourceRowEncoder::new(source, &self.shape, &field_columns)?.encode_all()?;
		if !self.partition_indices.is_empty() {
			let partitions = partition_batch(view, &self.partition_indices, source)?;
			resolve_partitions_flow(
				txn,
				self.storage.into(),
				&partitions.distinct,
				&mut self.verified_partitions,
			)?;
		}
		let base = self.reserve_rows(txn, encoded.len() as u64)?;
		let numbered: Vec<(RowNumber, EncodedBytes)> = encoded
			.into_iter()
			.enumerate()
			.map(|(index, row)| (RowNumber(base + index as u64), row))
			.collect();
		let admitted: Vec<PendingQueueItem> = numbered
			.iter()
			.map(|(row_number, row)| {
				let placement = placement_of(
					&self.shape,
					EncodedQueueRow::view(row),
					&self.partition_indices,
					self.ordered_by,
				);
				PendingQueueItem {
					queue: self.queue.id,
					partition: placement.partition,
					key_hash: placement.key_hash,
					row_number: *row_number,
					encoded: row.clone(),
				}
			})
			.collect();
		QueueWriter::new(txn, self.storage).insert(numbered)?;
		txn.pending.admit_queue_items(admitted);
		txn.emit(view.id(), Diff::insert(items))
	}
}

impl DurableSink for SinkQueueViewOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let change = decode_change_keeping(txn, change, &self.user_columns)?;
		let resolved = self.view.clone();
		let view = resolved.def();
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.enqueue(txn, view, post, QueueView::CHANGE_INSERT)?,
				Diff::Update {
					post,
					..
				} => self.enqueue(txn, view, post, QueueView::CHANGE_UPDATE)?,
				Diff::Remove {
					pre,
					..
				} => self.enqueue(txn, view, pre, QueueView::CHANGE_REMOVE)?,
			}
		}
		Ok(Change::from_flow(self.operator, change.version, Vec::new(), change.changed_at))
	}
}

#[cfg(test)]
mod tests;
