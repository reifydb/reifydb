// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::queue::EncodedQueueRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{dictionary::Dictionary, queue::Queue},
	internal_error,
	key::{any::TaggedKey, row::RowKey},
};
use reifydb_routine_abi::{error::RoutineError, output::ProcedureOutput};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		dictionary::DictionaryEntryId,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{
	named_columns, overlay_row,
	queue::{
		claim::{
			Lease, PROCEDURE,
			payload::{Cell, Payload, constraint_type_spec},
		},
		token::ClaimToken,
	},
};

pub(crate) fn claimed_columns(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	queue: &Queue,
	worker: &str,
	leases: &[Lease],
) -> Result<ProcedureOutput, RoutineError> {
	let mut tokens = Vec::with_capacity(leases.len());
	let mut items = Vec::with_capacity(leases.len());
	let mut attempts = Vec::with_capacity(leases.len());
	let mut deadlines = Vec::with_capacity(leases.len());
	let mut dictionaries: Vec<Option<Dictionary>> = Vec::with_capacity(queue.columns.len());
	for column in &queue.columns {
		dictionaries.push(match column.dictionary_id {
			Some(id) => catalog.find_dictionary(tx, id)?,
			None => None,
		});
	}
	let mut payloads: Vec<Payload> = queue
		.columns
		.iter()
		.zip(&dictionaries)
		.map(|(column, dictionary)| {
			let stored = match dictionary {
				Some(_) => TypeSpec {
					value_type: ValueType::DictionaryId(column.decoded_type().unwrap_or_else(
						|error| {
							panic!(
								"dictionary column {} cannot be claimed: {error}",
								column.name
							)
						},
					)),
					optional: column.constraint.is_optional(),
				},
				None => constraint_type_spec(&column.constraint),
			};
			Payload::new(stored, leases.len())
		})
		.collect();

	let keys: Vec<TaggedKey> = leases.iter().map(|lease| RowKey::new(queue.id, lease.row).into()).collect();
	let rows = tx.get(&keys)?;

	for (lease, stored) in leases.iter().zip(rows) {
		tokens.push(ClaimToken {
			queue: queue.id,
			partition: lease.partition.clone(),
			row: lease.row,
			attempt: lease.attempt,
			worker: worker.to_string(),
		}
		.format());
		items.push(lease.row.0);
		attempts.push(lease.attempt);
		deadlines.push(lease.deadline);

		push_payload(catalog, tx, queue, stored, &mut payloads)?;
	}

	let mut columns = named_columns(&[
		("token", TypeSpec::bare(ValueType::Utf8)),
		("item", TypeSpec::bare(ValueType::Uint64)),
		("attempt", TypeSpec::bare(ValueType::Uint32)),
		("deadline", TypeSpec::bare(ValueType::DateTime)),
	]);
	let mut payload_values: Vec<Vec<Value>> = Vec::with_capacity(queue.columns.len());

	for ((column, payload), dictionary) in queue.columns.iter().zip(payloads).zip(&dictionaries) {
		let values = match dictionary {
			Some(dictionary) => resolve_dictionary(
				dictionary,
				payload,
				constraint_type_spec(&column.constraint),
				|ids| tx.get_from_dictionary(dictionary, ids),
			)?,
			None => payload.finish().1,
		};
		payload_values.push(values);
		columns.push((column.name.clone(), constraint_type_spec(&column.constraint)));
	}
	columns.push((SystemColumn::RowNumbers.name().to_string(), TypeSpec::bare(SystemColumn::RowNumbers.ty())));

	let rows = tokens
		.into_iter()
		.zip(items)
		.zip(attempts)
		.zip(deadlines)
		.enumerate()
		.map(|(index, (((token, item), attempt), deadline))| {
			overlay_row(
				[
					Value::Utf8(token),
					Value::Uint64(item),
					Value::Uint32(attempt),
					Value::DateTime(deadline),
				]
				.into_iter()
				.chain(payload_values.iter().map(|values| values[index].clone()))
				.chain([Value::Uint64(item)]),
			)
		})
		.collect();

	Ok(ProcedureOutput {
		columns,
		rows,
	})
}

fn push_payload(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	queue: &Queue,
	stored: Option<MultiVersionRow<TaggedKey>>,
	payloads: &mut [Payload],
) -> Result<(), RoutineError> {
	let Some(stored) = stored else {
		for payload in payloads.iter_mut() {
			payload.push_none();
		}
		return Ok(());
	};

	let row = EncodedQueueRow::view(&stored.bytes);
	let shape_id = row.shape_id();
	let Some(shape) = catalog.get_or_load_row_shape(shape_id, tx)? else {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: format!("row shape {shape_id:?} not found for queue {}", queue.name),
		});
	};

	let bytes: &[u8] = stored.bytes.as_ref();
	for (index, (column, payload)) in queue.columns.iter().zip(payloads.iter_mut()).enumerate() {
		payload.push_cell(&column.name, &shape, index, bytes)?;
	}

	Ok(())
}

pub(crate) fn resolve_dictionary(
	dictionary: &Dictionary,
	payload: Payload,
	target: TypeSpec,
	resolve: impl FnOnce(&[DictionaryEntryId]) -> Result<Vec<Option<Value>>, ValueError>,
) -> Result<Vec<Value>, RoutineError> {
	let mut distinct: Vec<DictionaryEntryId> = Vec::new();
	let mut indexes: HashMap<u128, usize> = HashMap::new();
	let mut rows: Vec<Option<usize>> = Vec::with_capacity(payload.cells.len());
	for cell in &payload.cells {
		let Cell::Value(Value::DictionaryId(id, _)) = cell else {
			rows.push(None);
			continue;
		};
		let index = *indexes.entry(id.to_u128()).or_insert_with(|| {
			distinct.push(*id);
			distinct.len() - 1
		});
		rows.push(Some(index));
	}
	let values = match distinct.is_empty() {
		true => Vec::new(),
		false => resolve(&distinct)?,
	};
	if values.len() != distinct.len() {
		return Err(internal_error!(
			"a dictionary batch get answered {} values for {} ids",
			values.len(),
			distinct.len()
		)
		.into());
	}
	let mut found = Payload::new(target, values.len());
	let mut slots: Vec<Option<usize>> = Vec::with_capacity(values.len());
	for value in values {
		slots.push(value.map(|value| {
			found.push_value(value);
			found.cells.len() - 1
		}));
	}
	let (base, decoded) = found.finish();
	let none = Value::None {
		inner: base,
	};
	let mut out = Vec::with_capacity(rows.len());
	for row in rows {
		let Some(index) = row else {
			out.push(none.clone());
			continue;
		};
		let Some(slot) = slots[index] else {
			return Err(internal_error!(
				"dictionary {} ({:?}) has no entry for id {}",
				dictionary.name,
				dictionary.id,
				distinct[index].to_u128()
			)
			.into());
		};
		out.push(decoded[slot].clone());
	}
	Ok(out)
}

pub(crate) fn decodes(base: &ValueType, field: &ValueType) -> bool {
	match (base, field) {
		(
			ValueType::Decimal {
				..
			},
			ValueType::Decimal {
				..
			},
		) => true,
		(
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_),
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_),
		) => true,
		_ => base == field,
	}
}
