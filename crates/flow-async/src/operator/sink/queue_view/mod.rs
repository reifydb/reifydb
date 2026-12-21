// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, slice};

use reifydb_codec::row::{
	bytes::EncodedBytes, layout::RowLayout, queue::EncodedQueueRow, shape::registered::RegisteredRowShape,
	view::Row,
};
use reifydb_core::{
	actors::pending::PendingQueueItem,
	interface::{
		catalog::{
			column::{Column, view_layout},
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
	partition::{layout::PartitionLayout, ordered_by_index, placement_of},
	state::typed::typed_key,
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::sink::{
		SinkPlan, encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows,
		table::dictionary::{KnownIds, dictionary_encode_view_columns},
	},
	txn::Emit,
	writer::queue::QueueWriter,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};
use tracing::instrument;

use super::{
	DurableSink, decoded_input,
	ringbuffer_view::codec::{decode_u64, encode_u64},
};
use crate::transaction::{deferred::DeferredTransaction, state::StateExtension};

const NEXT_ROW_STATE: &str = "QueueViewNextRow";

pub struct SinkQueueViewOperator {
	operator: OperatorId,
	view: ResolvedView,
	queue: Queue,
	shape: RegisteredRowShape,
	storage: StorageId,
	user_columns: Vec<Column>,
	columns: Vec<Column>,
	durable: bool,
	partition_layout: PartitionLayout,
	ordered_by: Option<usize>,
	verified_partitions: HashSet<Partition>,
	known_ids: KnownIds,
	plan: Option<SinkPlan>,
	runtime_context: RuntimeContext,
	input_layout: Option<RowLayout>,
}

impl SinkQueueViewOperator {
	pub fn new(
		operator: OperatorId,
		view: ResolvedView,
		queue: Queue,
		shape: RegisteredRowShape,
		runtime_context: RuntimeContext,
	) -> Result<Self, ValueError> {
		let durable = view.def().columns().iter().any(|c| c.name == QueueView::SOURCE_ROWNUM_COLUMN);
		let user_columns: Vec<Column> = view
			.def()
			.columns()
			.iter()
			.filter(|c| c.name != QueueView::CHANGE_COLUMN && c.name != QueueView::SOURCE_ROWNUM_COLUMN)
			.cloned()
			.collect();
		let columns = [QueueView::CHANGE_COLUMN, QueueView::SOURCE_ROWNUM_COLUMN]
			.iter()
			.filter_map(|name| view.def().columns().iter().find(|c| c.name == *name).cloned());
		let columns = user_columns.iter().cloned().chain(columns).collect();
		Ok(Self {
			operator,
			storage: view.def().storage_id(),
			view,
			partition_layout: PartitionLayout::of(&queue.columns, &queue.partition_by),
			ordered_by: ordered_by_index(&queue)?,
			queue,
			shape,
			user_columns,
			columns,
			durable,
			verified_partitions: HashSet::new(),
			known_ids: KnownIds::default(),
			plan: None,
			runtime_context,
			input_layout: None,
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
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

	#[instrument(name = "flow::operator::sink::queue::enqueue", level = "trace", skip_all, fields(rows = rows.len()))]
	fn enqueue(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		layout: &RowLayout,
		rows: &[Row],
		change: &str,
	) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		let mut items = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			rows,
			&self.user_columns,
			&self.runtime_context,
		)?;
		for values in items.values.iter_mut() {
			values.push(Value::Utf8(change.to_string()));
		}
		if self.durable {
			if !layout.columns().iter().any(|column| column.name == SystemColumn::RowNumbers.name()) {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumnInBatch {
					column: SystemColumn::RowNumbers.name(),
				}));
			}
			let numbers = items.row_numbers()?;
			for (values, number) in items.values.iter_mut().zip(numbers) {
				values.push(Value::Uint64(number.0));
			}
		}
		let dict_encoded =
			dictionary_encode_view_columns(txn, &self.columns, &items.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&items.values);
		let encoded = encode_rows(&self.shape, &self.columns, source, &items)?;
		if !self.partition_layout.indices().is_empty() {
			let partitions = partition_rows(txn, &self.partition_layout, source)?;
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
					self.partition_layout.indices(),
					self.ordered_by,
				)?;
				Ok(PendingQueueItem {
					queue: self.queue.id,
					partition: placement.partition,
					key_hash: placement.key_hash,
					row_number: *row_number,
					encoded: row.clone(),
				})
			})
			.collect::<Result<_, ValueError>>()?;
		QueueWriter::new(txn, self.storage).insert(numbered)?;
		txn.pending.admit_queue_items(admitted);
		let items = items.with_values(dict_encoded);
		let columns = &self.columns;
		txn.emit(view.id(), items.len(), |_| Ok(Diff::insert(items.emitted(columns, &view_layout(view)?))))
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
		let version = change.version;
		let changed_at = change.changed_at;
		let (layout, change) =
			decoded_input(txn, self.operator, self.input_layout.as_ref(), change, &self.user_columns)?;
		let resolved = self.view.clone();
		let view = resolved.def();
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => self.enqueue(txn, view, &layout, post, QueueView::CHANGE_INSERT)?,
				Diff::Update {
					post,
					..
				} => self.enqueue(txn, view, &layout, post, QueueView::CHANGE_UPDATE)?,
				Diff::Remove {
					pre,
					..
				} => self.enqueue(txn, view, &layout, pre, QueueView::CHANGE_REMOVE)?,
			}
		}
		Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at))
	}
}

#[cfg(test)]
mod tests;
