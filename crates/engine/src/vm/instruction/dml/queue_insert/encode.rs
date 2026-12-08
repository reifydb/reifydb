// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use postcard::to_stdvec;
use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{
		bytes::RowBuilder,
		queue::EncodedQueueRowBuilder,
		shape::RowShape,
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{queue_deduplication_key_not_utf8, queue_not_before_not_datetime},
		query::column_not_found,
	},
	interface::catalog::{
		object::ObjectId,
		policy::{DataOp, PolicyTargetType},
	},
	internal_error,
	partition::QueuePlacement,
	value::column::key::extend_keys,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::{QUEUE_DEDUPLICATION_KEY_FIELD, QUEUE_NOT_BEFORE_FIELD};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions, return_error,
	value::{Value, column_view::ColumnView, datetime::DateTime, partition::Partition, value_type::ValueType},
};

use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	queue::partition::ordered_by_index,
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			columns::{
				CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, partition_value,
				row_partitions, sumtype_variant_tags,
			},
			input::{drain_rows, row_columns, unknown_column},
			queue_insert::{
				QueueTarget,
				dedup::{PendingItem, declared_key_indices, declared_keys},
			},
			time::RowTime,
		},
		services::Services,
		volcano::{
			layout::RowLayout,
			query::{QueryContext, QueryNode},
		},
	},
};

#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_and_encode_input_rows(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &QueueTarget<'_>,
	shape: &RowShape,
	context: &Arc<QueryContext>,
	symbols: &SymbolTable,
	input_node: &mut Box<dyn QueryNode>,
	fragments: &InputFragments,
	has_deduplication: bool,
	has_not_before: bool,
) -> Result<Vec<PendingItem>, ValueError> {
	let queue = target.queue;
	let input = drain_rows(input_node, txn, context)?;
	if input.is_empty() {
		return Ok(Vec::new());
	}
	let layout = input_node.layout();
	let evaluator = PolicyEvaluator::new(services, symbols);
	if let Some(compiled) = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&queue.name,
		DataOp::Insert,
		PolicyTargetType::Queue,
	)? {
		let policies = evaluator.bind_rows(&compiled, layout, txn.identity(), false);
		for row in &input {
			policies.enforce(row)?;
		}
	}
	if let Some(unknown) = unknown_column(layout, |name| {
		queue.columns.iter().any(|c| c.name == name)
			|| (has_deduplication && name == QUEUE_DEDUPLICATION_KEY_FIELD)
			|| (has_not_before && name == QUEUE_NOT_BEFORE_FIELD)
	}) {
		return_error!(column_not_found(fragments.column(unknown)));
	}

	let declared_key_indices = declared_key_indices(queue)?;
	let ordered_by = ordered_by_index(queue)?;
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &queue.columns)?;
	let pipeline = ColumnPipeline {
		columns: &queue.columns,
		sequences: Some(queue.id.into()),
		series_key: None,
		fragments,
		context,
		variant_tags: &variant_tags,
	};
	let not_before_slot = has_not_before.then(|| named_slot(layout, QUEUE_NOT_BEFORE_FIELD)).flatten();
	let statement_key = declared_key_indices.is_none() && has_deduplication;
	let key_slot = statement_key.then(|| named_slot(layout, QUEUE_DEDUPLICATION_KEY_FIELD)).flatten();
	let slots = input_slots(layout, &queue.columns);
	let mut cast = CastRows::default();
	let mut not_befores: Vec<Option<DateTime>> = Vec::with_capacity(input.len());
	for row in &input {
		not_befores.push(read_not_before(target, not_before_slot.map(|slot| row.value(slot)))?);
		pipeline.cast_row(row, &slots, &mut cast)?;
		if let Some(slot) = key_slot {
			check_statement_key(target, row.value(slot))?;
		}
	}
	let statement_keys = match key_slot {
		Some(_) => Some(statement_key_bytes(layout, &input)?),
		None => None,
	};
	intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;
	pipeline.fill_sequences(services, txn, &mut cast)?;

	let partitions = row_partitions(&queue.columns, &queue.partition_by, cast.rows());
	let mut verified = HashMap::new();
	resolve_partitions(txn, ObjectId::queue(queue.id), &partitions.distinct, &mut verified)?;
	let now = services.runtime_context.clock.now();
	let times = RowTime::new(&queue.name, &queue.time, shape);
	let mut encoded = Vec::with_capacity(cast.len());
	for (index, not_before) in not_befores.iter().enumerate() {
		let mut row: EncodedQueueRowBuilder = shape.allocate_queue();
		cast.write(shape, index, &mut row);
		if let Some(instant) = not_before {
			row.set_not_before(*instant);
		}
		row.set_timestamps(now, now);
		if let Some(time) = times.inserted(&row, now)? {
			row.set_time(time);
		}
		encoded.push(row.freeze_bytes());
	}

	let keys: Vec<Option<Vec<u8>>> = match (&declared_key_indices, statement_keys) {
		(Some(indices), _) => declared_keys(shape, &encoded, indices)?.into_iter().map(Some).collect(),
		(None, Some(keys)) => keys.into_iter().map(Some).collect(),
		(None, None) => vec![None; encoded.len()],
	};
	let mut pending: Vec<PendingItem> = Vec::with_capacity(encoded.len());
	for (index, ((encoded, deduplication_key), not_before)) in
		encoded.into_iter().zip(keys).zip(not_befores).enumerate()
	{
		let placement = QueuePlacement::new(
			partitions.rows.get(index).copied(),
			ordered_by.map(|column| Partition::of(&[partition_value(cast.value(index, column))])),
		);
		reifydb_assertions! {
			assert_eq!(
				crate::queue::partition::placement_of(
					shape,
					reifydb_codec::row::queue::EncodedQueueRow::view(&encoded),
					&crate::queue::partition::partition_by_indices(queue),
					ordered_by,
				),
				placement,
				"a queue row must be placed where hydration places its stored row"
			);
		}
		pending.push(PendingItem {
			encoded,
			placement,
			deduplication_key,
			not_before,
		});
	}
	Ok(pending)
}

fn named_slot(layout: &RowLayout, name: &str) -> Option<RowSlot> {
	layout.user_columns().filter(|column| column.name == name).last().map(|column| column.slot)
}

fn check_statement_key(target: &QueueTarget<'_>, value: Value) -> Result<(), ValueError> {
	match value {
		Value::None {
			..
		}
		| Value::Utf8(_) => Ok(()),
		other => Err(ValueError(Box::new(queue_deduplication_key_not_utf8(
			Fragment::internal(target.queue.name.clone()),
			other.get_type().to_string().as_str(),
		)))),
	}
}

fn statement_key_bytes(layout: &RowLayout, input: &[Row]) -> Result<Vec<Vec<u8>>, ValueError> {
	let rows: Vec<&Row> = input.iter().collect();
	let columns = row_columns(layout, &rows, |name| name != QUEUE_DEDUPLICATION_KEY_FIELD);
	let (field, array) = columns
		.last()
		.ok_or_else(|| internal_error!("queue insert reads no {} column", QUEUE_DEDUPLICATION_KEY_FIELD))?;
	let view = ColumnView::try_from((array, field.as_ref()))?;
	let mut keys: Vec<KeySerializer> = (0..view.len()).map(|_| KeySerializer::new()).collect();
	if matches!(
		view.base_type(),
		ValueType::Digest { .. } | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
	) {
		for (row, key) in keys.iter_mut().enumerate() {
			key.extend_bytes(
				to_stdvec(&view.get_value(row)).expect("postcard serialization of a Value is total"),
			);
		}
	} else {
		extend_keys(&view, &mut keys)?;
	}
	Ok(keys.into_iter().map(|key| key.finish().to_vec()).collect())
}

fn read_not_before(target: &QueueTarget<'_>, value: Option<Value>) -> Result<Option<DateTime>, ValueError> {
	let Some(value) = value else {
		return Ok(None);
	};
	match value.unwrap_any() {
		Value::None {
			..
		} => Ok(None),
		Value::DateTime(instant) => Ok(Some(*instant)),
		_ => Err(ValueError(Box::new(queue_not_before_not_datetime(
			Fragment::internal(target.queue.name.clone()),
			value.get_type().to_string().as_str(),
		)))),
	}
}
