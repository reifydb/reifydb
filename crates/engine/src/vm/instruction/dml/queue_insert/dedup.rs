// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use postcard::to_stdvec;
use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{bytes::EncodedBytes, queue_deduplication::EncodedQueueDeduplicationRow, shape::RowShape},
};
use reifydb_core::{
	expression::Expression,
	interface::catalog::queue::{Queue, decode_queue_deduplication, encode_queue_deduplication},
	internal_error,
	key::{any::TaggedKey, queue::QueueDeduplicationKey, row::RowKey},
	partition::QueuePlacement,
	return_internal_error,
	value::{
		batch::{batch, encoded::decode_cells},
		column::{builder::ColumnBuilder, factory, key::extend_keys},
	},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::QUEUE_CREATED_COLUMN;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		row_number::RowNumber,
		system_columns::{SystemColumn, system_column, user_columns, with_system_column},
		value_type::ValueType,
	},
};

use crate::vm::{
	instruction::dml::returning::{
		decode_returning_dictionaries, decode_rows_to_columns, evaluate_returning, with_absent_pre_image,
	},
	services::Services,
};

pub(crate) struct PendingItem {
	pub(crate) encoded: EncodedBytes,
	pub(crate) placement: QueuePlacement,
	pub(crate) deduplication_key: Option<Vec<u8>>,
	pub(crate) not_before: Option<DateTime>,
}

pub(crate) enum Outcome {
	Fresh,
	Duplicate {
		row_number: RowNumber,
		encoded: Option<EncodedBytes>,
	},
	DuplicateInBatch {
		origin: usize,
	},
}

pub(crate) struct ReturnedRow {
	pub(crate) created: bool,
	pub(crate) row_number: RowNumber,
	pub(crate) encoded: EncodedBytes,
}

pub(crate) fn deduplication_record(
	queue: &Queue,
	key: &[u8],
	row_number: RowNumber,
	now: DateTime,
) -> (TaggedKey, EncodedBytes) {
	let ttl = queue.deduplicate.as_ref().map(|d| d.ttl).unwrap_or(Duration::MAX);
	let record = encode_queue_deduplication(row_number, now.saturating_add(ttl));
	(QueueDeduplicationKey::new(queue.id, key).into(), record.into_bytes())
}

pub(crate) fn resolve_duplicates(
	txn: &mut Transaction<'_>,
	queue: &Queue,
	pending: &[PendingItem],
	now: DateTime,
) -> Result<Vec<Outcome>, ValueError> {
	let mut lookups: HashMap<&[u8], usize> = HashMap::new();
	let mut record_keys = Vec::new();
	for key in pending.iter().filter_map(|item| item.deduplication_key.as_deref()) {
		lookups.entry(key).or_insert_with(|| {
			record_keys.push(QueueDeduplicationKey::new(queue.id, key).into());
			record_keys.len() - 1
		});
	}
	if record_keys.is_empty() {
		return Ok(pending.iter().map(|_| Outcome::Fresh).collect());
	}

	let mut live = Vec::with_capacity(record_keys.len());
	for stored in txn.get(&record_keys)? {
		let Some(stored) = stored else {
			live.push(None);
			continue;
		};
		let Some((row_number, expires_at)) =
			decode_queue_deduplication(EncodedQueueDeduplicationRow::view(&stored.bytes))
		else {
			return_internal_error!(
				"Queue {} deduplication record is {} bytes wide, too short for its header. This indicates a corrupt record.",
				queue.name,
				stored.bytes.len()
			)
		};
		live.push((expires_at > now).then_some(row_number));
	}

	let mut duplicate_rows: Vec<RowNumber> = live.iter().flatten().copied().collect();
	duplicate_rows.sort();
	duplicate_rows.dedup();
	let row_keys: Vec<TaggedKey> = duplicate_rows.iter().map(|row| RowKey::new(queue.id, *row).into()).collect();
	let encoded_rows: HashMap<RowNumber, EncodedBytes> = if row_keys.is_empty() {
		HashMap::new()
	} else {
		duplicate_rows
			.iter()
			.zip(txn.get(&row_keys)?)
			.filter_map(|(row, stored)| stored.map(|stored| (*row, stored.bytes)))
			.collect()
	};

	let mut outcomes = Vec::with_capacity(pending.len());
	let mut seen: HashMap<&[u8], usize> = HashMap::new();
	for (index, item) in pending.iter().enumerate() {
		let Some(key) = item.deduplication_key.as_deref() else {
			outcomes.push(Outcome::Fresh);
			continue;
		};

		if let Some(&origin) = seen.get(key) {
			outcomes.push(Outcome::DuplicateInBatch {
				origin,
			});
			continue;
		}

		if let Some(row_number) = live[lookups[key]] {
			outcomes.push(Outcome::Duplicate {
				row_number,
				encoded: encoded_rows.get(&row_number).cloned(),
			});
			continue;
		}

		seen.insert(key, index);
		outcomes.push(Outcome::Fresh);
	}

	Ok(outcomes)
}

pub(crate) fn project_returning(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	symbols: &mut SymbolTable,
	queue: &Queue,
	shape: &RowShape,
	returning_exprs: &[Expression],
	returned: &[ReturnedRow],
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let rows: Vec<(RowNumber, EncodedBytes)> =
		returned.iter().map(|row| (row.row_number, row.encoded.clone())).collect();
	let columns = decode_rows_to_columns(shape, &rows)?;
	let columns = truncate_to_declared(columns, queue.columns.len())?;
	let columns = decode_returning_dictionaries(services, txn, &queue.columns, columns)?;
	let columns = with_absent_pre_image(columns)?;

	let mut user: Vec<(FieldRef, ArrayRef)> =
		user_columns(&columns).map(|(field, array)| (field.clone(), array.clone())).collect();
	user.push(factory::bool(QUEUE_CREATED_COLUMN, returned.iter().map(|row| row.created)));
	let columns = rebuild_with_user_columns(&columns, user)?;

	evaluate_returning(services, symbols, returning_exprs, columns, caller, &txn.context().statement)
}

pub(crate) fn declared_key_indices(queue: &Queue) -> Result<Option<Vec<usize>>, ValueError> {
	let Some(deduplicate) = &queue.deduplicate else {
		return Ok(None);
	};
	let mut indices = Vec::with_capacity(deduplicate.by.len());
	for column in &deduplicate.by {
		let index = queue.columns.iter().position(|c| c.name == *column).ok_or_else(|| {
			internal_error!("queue {} deduplicates by {} which is not a column", queue.name, column)
		})?;
		indices.push(index);
	}
	Ok(Some(indices))
}

pub(crate) fn declared_keys(
	shape: &RowShape,
	rows: &[EncodedBytes],
	indices: &[usize],
) -> Result<Vec<Vec<u8>>, ValueError> {
	let mut keys: Vec<KeySerializer> = rows.iter().map(|_| KeySerializer::new()).collect();
	for &index in indices {
		let field = &shape.fields()[index];
		let field_type = field.constraint.get_type();
		if matches!(
			field_type.inner_type(),
			ValueType::Digest { .. }
				| ValueType::Any | ValueType::List(_)
				| ValueType::Record(_) | ValueType::Tuple(_)
		) {
			for (key, row) in keys.iter_mut().zip(rows) {
				let value = shape.get_value(row, index);
				key.extend_bytes(
					to_stdvec(&value).expect("postcard serialization of a Value is total"),
				);
			}
		} else {
			let mut builder = ColumnBuilder::with_capacity(field_type, rows.len());
			decode_cells(&mut builder, &field.name, shape, index, rows)?;
			let column = builder.finish(&field.name);
			extend_keys(&ColumnView::try_from(&column)?, &mut keys)?;
		}
	}
	Ok(keys.into_iter().map(|key| key.finish().to_vec()).collect())
}

#[inline]
fn truncate_to_declared(columns: RecordBatch, declared: usize) -> Result<RecordBatch, ValueError> {
	let kept: Vec<(FieldRef, ArrayRef)> =
		user_columns(&columns).take(declared).map(|(field, array)| (field.clone(), array.clone())).collect();
	rebuild_with_user_columns(&columns, kept)
}

fn rebuild_with_user_columns(source: &RecordBatch, user: Vec<(FieldRef, ArrayRef)>) -> Result<RecordBatch, ValueError> {
	let mut out = batch(user)?;
	for column in SystemColumn::ALL {
		if let Some(array) = system_column(source, column) {
			out = with_system_column(out, column, array.clone())?;
		}
	}
	Ok(out)
}
