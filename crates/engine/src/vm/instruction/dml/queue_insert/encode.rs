// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use postcard::to_stdvec;
use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{bytes::RowBuilder, queue::EncodedQueueRowBuilder, shape::RowShape},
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
	partition::{QueuePlacement, partitions_of_batch},
	value::column::key::extend_keys,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::{QUEUE_DEDUPLICATION_KEY_FIELD, QUEUE_NOT_BEFORE_FIELD};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions, return_error,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		datetime::DateTime,
		system_columns::user_columns,
		value_type::ValueType,
	},
};

use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	queue::partition::ordered_by_index,
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			columns::{
				CastColumns, ColumnPipeline, Failure, input_views, intern_dictionary_columns,
				sumtype_variant_tags,
			},
			partition::queue_batch_partitions,
			queue_insert::{
				QueueTarget,
				dedup::{PendingItem, declared_key_indices, declared_keys},
			},
			time::{EventColumn, RowTime, populator_index},
		},
		services::Services,
		volcano::query::{QueryContext, QueryNode},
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
	let mut mutable_context = (**context).clone();
	let declared_key_indices = declared_key_indices(target.queue)?;
	let ordered_by = ordered_by_index(target.queue)?;
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &target.queue.columns)?;
	let pipeline = ColumnPipeline {
		columns: &target.queue.columns,
		sequences: Some(target.queue.id.into()),
		series_key: None,
		fragments,
		context,
		variant_tags: &variant_tags,
	};
	let mut casts: Vec<CastColumns> = Vec::new();
	let mut not_befores: Vec<Vec<Option<DateTime>>> = Vec::new();
	let mut statement_keys: Vec<Option<Vec<Vec<u8>>>> = Vec::new();

	while let Some(columns) = input_node.next(txn, &mut mutable_context)? {
		PolicyEvaluator::new(services, symbols).enforce_write_policies(
			txn,
			target.namespace.name(),
			&target.queue.name,
			DataOp::Insert,
			&columns,
			PolicyTargetType::Queue,
		)?;
		if let Some((unknown, _)) = user_columns(&columns).find(|(field, _)| {
			!(target.queue.columns.iter().any(|c| &c.name == field.name())
				|| (has_deduplication && field.name() == QUEUE_DEDUPLICATION_KEY_FIELD)
				|| (has_not_before && field.name() == QUEUE_NOT_BEFORE_FIELD))
		}) {
			return_error!(column_not_found(fragments.column(unknown.name())));
		}

		let rows = columns.num_rows();
		let not_before_view = match has_not_before {
			true => named_view(&columns, QUEUE_NOT_BEFORE_FIELD)?,
			false => None,
		};
		let (not_before, not_before_failure) = read_not_before(target, not_before_view.as_ref(), rows);
		let key_view = match declared_key_indices.is_none() && has_deduplication {
			true => named_view(&columns, QUEUE_DEDUPLICATION_KEY_FIELD)?,
			false => None,
		};
		let key_failure = key_view.as_ref().and_then(|view| statement_key_failure(target, &pipeline, view));

		let inputs = input_views(&columns, &target.queue.columns)?;
		let earliest = Failure::earliest([not_before_failure, key_failure]);
		let cast = pipeline.cast_target_columns(&inputs, rows, earliest)?;

		statement_keys.push(key_view.as_ref().map(statement_key_bytes).transpose()?);
		not_befores.push(not_before);
		casts.push(cast);
	}
	intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut casts)?;
	pipeline.fill_sequences(services, txn, &mut casts)?;

	let populator = populator_index(&target.queue.time, shape);
	let mut pending: Vec<PendingItem> = Vec::new();
	let mut verified = HashMap::new();
	for ((cast, not_before), statement_keys) in casts.iter().zip(not_befores).zip(statement_keys) {
		let partitions = queue_batch_partitions(target.queue, cast)?;
		resolve_partitions(txn, ObjectId::queue(target.queue.id), &partitions.distinct, &mut verified)?;
		let ordered = ordered_by
			.map(|index| cast.view(index).map(|view| partitions_of_batch(&[view]).rows))
			.transpose()?;
		let mut rows: Vec<EncodedQueueRowBuilder> = (0..cast.rows()).map(|_| shape.allocate_queue()).collect();
		cast.write(shape, &mut rows)?;
		let now = services.runtime_context.clock.now();
		let times = RowTime::new(
			&target.queue.name,
			&target.queue.time,
			shape,
			populator.map(|index| cast.view(index)).transpose()?,
		);
		let mut encoded = Vec::with_capacity(rows.len());
		for (index, (mut row, not_before)) in rows.into_iter().zip(&not_before).enumerate() {
			if let Some(instant) = not_before {
				row.set_not_before(*instant);
			}
			row.set_timestamps(now, now);
			if let Some(time) = times.inserted(index, &row, now)? {
				row.set_time(time);
			}
			encoded.push(row.freeze_bytes());
		}

		let keys: Vec<Option<Vec<u8>>> = match (&declared_key_indices, statement_keys) {
			(Some(indices), _) => declared_keys(shape, &encoded, indices)?.into_iter().map(Some).collect(),
			(None, Some(keys)) => keys.into_iter().map(Some).collect(),
			(None, None) => vec![None; encoded.len()],
		};
		for (index, ((encoded, deduplication_key), not_before)) in
			encoded.into_iter().zip(keys).zip(not_before).enumerate()
		{
			let placement = QueuePlacement::new(
				partitions.rows.get(index).copied(),
				ordered.as_ref().map(|hashes| hashes[index]),
			);
			reifydb_assertions! {
				assert_eq!(
					crate::queue::partition::placement_of(
						shape,
						reifydb_codec::row::queue::EncodedQueueRow::view(&encoded),
						&crate::queue::partition::partition_by_indices(target.queue),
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
	}

	Ok(pending)
}

fn named_view<'a>(columns: &'a RecordBatch, name: &str) -> Result<Option<ColumnView<'a>>, ValueError> {
	user_columns(columns)
		.filter(|(field, _)| field.name() == name)
		.last()
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.transpose()
}

fn statement_key_failure(
	target: &QueueTarget<'_>,
	pipeline: &ColumnPipeline<'_>,
	view: &ColumnView<'_>,
) -> Option<Failure> {
	if matches!(view.data, ViewData::Utf8 { .. } | ViewData::None { .. }) {
		return None;
	}
	(0..view.len()).find_map(|row| match view.get_value(row) {
		Value::None {
			..
		}
		| Value::Utf8(_) => None,
		other => Some(Failure::after_columns(
			pipeline,
			row,
			ValueError(Box::new(queue_deduplication_key_not_utf8(
				Fragment::internal(target.queue.name.clone()),
				other.get_type().to_string().as_str(),
			))),
		)),
	})
}

fn statement_key_bytes(view: &ColumnView<'_>) -> Result<Vec<Vec<u8>>, ValueError> {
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
		extend_keys(view, &mut keys)?;
	}
	Ok(keys.into_iter().map(|key| key.finish().to_vec()).collect())
}

fn read_not_before(
	target: &QueueTarget<'_>,
	view: Option<&ColumnView<'_>>,
	rows: usize,
) -> (Vec<Option<DateTime>>, Option<Failure>) {
	let Some(view) = view else {
		return (vec![None; rows], None);
	};
	match view.data {
		ViewData::DateTime(_) => {
			let column = EventColumn::new(Some(view.clone()));
			return ((0..rows).map(|row| column.at(row)).collect(), None);
		}
		ViewData::None {
			..
		} => return (vec![None; rows], None),
		_ => {}
	}
	let mut values = Vec::with_capacity(rows);
	for row in 0..rows {
		let value = view.get_value(row);
		match value.unwrap_any() {
			Value::None {
				..
			} => values.push(None),
			Value::DateTime(instant) => values.push(Some(*instant)),
			_ => {
				let error = ValueError(Box::new(queue_not_before_not_datetime(
					Fragment::internal(target.queue.name.clone()),
					value.get_type().to_string().as_str(),
				)));
				values.resize(rows, None);
				return (values, Some(Failure::before_columns(row, error)));
			}
		}
	}
	(values, None)
}
