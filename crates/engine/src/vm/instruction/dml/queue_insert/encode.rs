// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{
		bytes::{EncodedBytes, RowBuilder},
		layout::RowLayout,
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
	partition::{QueuePlacement, ordered_key_hash},
	value::key::extend_stored_key,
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
		datetime::DateTime,
		partition::{Partition, extend_hash_key},
		sumtype::SumTypeId,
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
				CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions,
				sumtype_variant_tags,
			},
			input::{drain_rows, unknown_column},
			queue_insert::{
				QueueTarget,
				dedup::{PendingItem, declared_key_indices, declared_keys},
			},
			time::RowTime,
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
	let input = drain_rows(input_node, txn, context)?;
	if input.is_empty() {
		return Ok(Vec::new());
	}
	let insert = QueueInput {
		services,
		symbols,
		target,
		shape,
		context,
		fragments,
		layout: input_node.layout(),
		rows: &input,
		has_deduplication,
		has_not_before,
	};
	insert.encode(txn)
}

struct QueueInput<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
	target: &'a QueueTarget<'a>,
	shape: &'a RowShape,
	context: &'a QueryContext,
	fragments: &'a InputFragments,
	layout: &'a RowLayout,
	rows: &'a [Row],
	has_deduplication: bool,
	has_not_before: bool,
}

struct QueueColumns {
	declared_keys: Option<Vec<usize>>,
	ordered_by: Option<usize>,
}

struct CastQueueRows {
	cast: CastRows,
	not_befores: Vec<Option<DateTime>>,
	statement_keys: Option<Vec<Vec<u8>>>,
	partitions: Vec<Partition>,
}

impl QueueInput<'_> {
	fn encode(&self, transaction: &mut Transaction<'_>) -> Result<Vec<PendingItem>, ValueError> {
		self.enforce_policies(transaction)?;
		self.refuse_unknown_columns()?;
		let columns = self.resolve_queue_columns()?;
		let mut input = self.cast_rows(transaction, &columns)?;
		let encoded = self.encode_rows(&input)?;
		let statement_keys = input.statement_keys.take();
		let keys = self.build_deduplication_keys(&columns, &encoded, statement_keys)?;
		let placements = self.place_rows(&columns, &input, &encoded);
		let pending = build_pending_items(encoded, placements, keys, input.not_befores);
		Ok(pending)
	}

	fn enforce_policies(&self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let Some(compiled) = evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.queue.name,
			DataOp::Insert,
			PolicyTargetType::Queue,
		)?
		else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(&compiled, self.layout, transaction.identity(), false);
		for row in self.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		if let Some(unknown) = unknown_column(self.layout, |name| {
			self.target.queue.columns.iter().any(|column| column.name == name)
				|| (self.has_deduplication && name == QUEUE_DEDUPLICATION_KEY_FIELD)
				|| (self.has_not_before && name == QUEUE_NOT_BEFORE_FIELD)
		}) {
			return_error!(column_not_found(self.fragments.column(unknown)));
		}
		Ok(())
	}

	fn resolve_queue_columns(&self) -> Result<QueueColumns, ValueError> {
		Ok(QueueColumns {
			declared_keys: declared_key_indices(self.target.queue)?,
			ordered_by: ordered_by_index(self.target.queue)?,
		})
	}

	fn cast_rows(
		&self,
		transaction: &mut Transaction<'_>,
		columns: &QueueColumns,
	) -> Result<CastQueueRows, ValueError> {
		let catalog = &self.services.catalog;
		let variant_tags = sumtype_variant_tags(catalog, transaction, &self.target.queue.columns)?;
		let pipeline = self.build_pipeline(&variant_tags);
		let key_slot = self.find_statement_key_slot(columns);
		let (mut cast, instants) = self.read_rows(&pipeline, key_slot)?;
		let statement_keys = self.build_statement_keys(key_slot)?;
		intern_dictionary_columns(catalog, transaction, pipeline.columns, pipeline.series_key, &mut cast)?;
		pipeline.fill_sequences(self.services, transaction, &mut cast)?;
		let partitions = self.resolve_row_partitions(transaction, &cast)?;
		let rows = CastQueueRows {
			cast,
			not_befores: instants,
			statement_keys,
			partitions,
		};
		Ok(rows)
	}

	fn build_pipeline<'p>(&'p self, variant_tags: &'p HashMap<SumTypeId, Vec<u8>>) -> ColumnPipeline<'p> {
		ColumnPipeline {
			columns: &self.target.queue.columns,
			sequences: Some(self.target.queue.id.into()),
			series_key: None,
			fragments: self.fragments,
			context: self.context,
			variant_tags,
		}
	}

	fn find_statement_key_slot(&self, columns: &QueueColumns) -> Option<RowSlot> {
		match (&columns.declared_keys, self.has_deduplication) {
			(None, true) => named_slot(self.layout, QUEUE_DEDUPLICATION_KEY_FIELD),
			_ => None,
		}
	}

	fn find_not_before_slot(&self) -> Option<RowSlot> {
		match self.has_not_before {
			true => named_slot(self.layout, QUEUE_NOT_BEFORE_FIELD),
			false => None,
		}
	}

	fn read_rows(
		&self,
		pipeline: &ColumnPipeline<'_>,
		key_slot: Option<RowSlot>,
	) -> Result<(CastRows, Vec<Option<DateTime>>), ValueError> {
		let not_before_slot = self.find_not_before_slot();
		let slots = input_slots(self.layout, &self.target.queue.columns);
		let reader = QueueRowReader {
			target: self.target,
			pipeline,
			slots: &slots,
			not_before_slot,
			key_slot,
		};
		let mut cast = CastRows::default();
		let instants = reader.read_all(self.rows, &mut cast)?;
		Ok((cast, instants))
	}

	fn build_statement_keys(&self, key_slot: Option<RowSlot>) -> Result<Option<Vec<Vec<u8>>>, ValueError> {
		if key_slot.is_none() {
			return Ok(None);
		}
		let column = self
			.layout
			.user_columns()
			.find(|column| column.name == QUEUE_DEDUPLICATION_KEY_FIELD)
			.ok_or_else(|| {
				internal_error!("queue insert reads no {} column", QUEUE_DEDUPLICATION_KEY_FIELD)
			})?;
		let base_type = column.field_type.value_type;
		let postcard = matches!(
			base_type,
			ValueType::Digest { .. } | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
		);
		let mut keys = Vec::with_capacity(self.rows.len());
		for row in self.rows {
			let value = row.value(column.slot);
			let mut key = KeySerializer::new();
			match postcard {
				true => {
					key.extend_bytes(extend_hash_key(&value, Vec::new()));
				}
				false => extend_stored_key(&mut key, &value, &base_type)?,
			}
			keys.push(key.finish().to_vec());
		}
		Ok(Some(keys))
	}

	fn resolve_row_partitions(
		&self,
		transaction: &mut Transaction<'_>,
		cast: &CastRows,
	) -> Result<Vec<Partition>, ValueError> {
		let queue = self.target.queue;
		let partitions = row_partitions(
			&self.services.catalog,
			transaction,
			&queue.columns,
			&queue.partition_by,
			cast.rows(),
		)?;
		let object = ObjectId::queue(queue.id);
		resolve_partitions(transaction, object, &partitions.distinct, &mut HashSet::new())?;
		Ok(partitions.rows)
	}

	fn encode_rows(&self, input: &CastQueueRows) -> Result<Vec<EncodedBytes>, ValueError> {
		let now = self.services.runtime_context.clock.now();
		let times = RowTime::new(&self.target.queue.name, &self.target.queue.time, self.shape);
		let mut encoded = Vec::with_capacity(input.cast.len());
		for (index, earliest) in input.not_befores.iter().enumerate() {
			let mut row: EncodedQueueRowBuilder = self.shape.allocate_queue();
			input.cast.write(self.shape, index, &mut row);
			if let Some(instant) = earliest {
				row.set_not_before(*instant);
			}
			row.set_timestamps(now, now);
			if let Some(time) = times.inserted(&row, now)? {
				row.set_time(time);
			}
			encoded.push(row.freeze_bytes());
		}
		Ok(encoded)
	}

	fn build_deduplication_keys(
		&self,
		columns: &QueueColumns,
		encoded: &[EncodedBytes],
		statement_keys: Option<Vec<Vec<u8>>>,
	) -> Result<Vec<Option<Vec<u8>>>, ValueError> {
		let keys = match (&columns.declared_keys, statement_keys) {
			(Some(indices), _) => {
				declared_keys(self.shape, encoded, indices)?.into_iter().map(Some).collect()
			}
			(None, Some(keys)) => keys.into_iter().map(Some).collect(),
			(None, None) => vec![None; encoded.len()],
		};
		Ok(keys)
	}

	fn place_rows(
		&self,
		columns: &QueueColumns,
		input: &CastQueueRows,
		encoded: &[EncodedBytes],
	) -> Vec<QueuePlacement> {
		let mut placements = Vec::with_capacity(encoded.len());
		for index in 0..encoded.len() {
			let placement = QueuePlacement::new(
				input.partitions.get(index).cloned(),
				columns.ordered_by.map(|column| ordered_key_hash(input.cast.value(index, column))),
			);
			reifydb_assertions! {
				assert_eq!(
					crate::queue::partition::placement_of(
						self.shape,
						reifydb_codec::row::queue::EncodedQueueRow::view(&encoded[index]),
						&crate::queue::partition::partition_by_indices(self.target.queue),
						columns.ordered_by,
					)
					.ok()
					.as_ref(),
					Some(&placement),
					"a queue row must be placed where hydration places its stored row"
				);
			}
			placements.push(placement);
		}
		placements
	}
}

struct QueueRowReader<'a> {
	target: &'a QueueTarget<'a>,
	pipeline: &'a ColumnPipeline<'a>,
	slots: &'a [Option<RowSlot>],
	not_before_slot: Option<RowSlot>,
	key_slot: Option<RowSlot>,
}

impl QueueRowReader<'_> {
	fn read_all(&self, rows: &[Row], cast: &mut CastRows) -> Result<Vec<Option<DateTime>>, ValueError> {
		let count = rows.len();
		let mut instants = Vec::with_capacity(count);
		for row in rows {
			self.read_into(row, cast, &mut instants)?;
		}
		Ok(instants)
	}

	fn read_into(
		&self,
		row: &Row,
		cast: &mut CastRows,
		instants: &mut Vec<Option<DateTime>>,
	) -> Result<(), ValueError> {
		let instant = self.read_not_before(row)?;
		instants.push(instant);
		self.pipeline.cast_row(row, self.slots, cast)?;
		self.check_statement_key(row)
	}

	fn read_not_before(&self, row: &Row) -> Result<Option<DateTime>, ValueError> {
		let Some(slot) = self.not_before_slot else {
			return Ok(None);
		};
		let value = row.value(slot);
		match value.unwrap_any() {
			Value::None {
				..
			} => Ok(None),
			Value::DateTime(instant) => Ok(Some(*instant)),
			_ => Err(ValueError(Box::new(queue_not_before_not_datetime(
				Fragment::internal(self.target.queue.name.clone()),
				value.get_type().to_string().as_str(),
			)))),
		}
	}

	fn check_statement_key(&self, row: &Row) -> Result<(), ValueError> {
		let Some(slot) = self.key_slot else {
			return Ok(());
		};
		match row.value(slot) {
			Value::None {
				..
			}
			| Value::Utf8(_) => Ok(()),
			other => Err(ValueError(Box::new(queue_deduplication_key_not_utf8(
				Fragment::internal(self.target.queue.name.clone()),
				other.get_type().to_string().as_str(),
			)))),
		}
	}
}

fn build_pending_items(
	encoded: Vec<EncodedBytes>,
	placements: Vec<QueuePlacement>,
	keys: Vec<Option<Vec<u8>>>,
	instants: Vec<Option<DateTime>>,
) -> Vec<PendingItem> {
	encoded.into_iter()
		.zip(placements)
		.zip(keys)
		.zip(instants)
		.map(|(((encoded, placement), deduplication_key), instant)| PendingItem {
			encoded,
			placement,
			deduplication_key,
			not_before: instant,
		})
		.collect()
}

fn named_slot(layout: &RowLayout, name: &str) -> Option<RowSlot> {
	layout.user_columns().filter(|column| column.name == name).last().map(|column| column.slot)
}
