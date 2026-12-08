// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_catalog::{
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_core::{
	interface::catalog::{
		namespace::Namespace, object::ObjectId, policy::PolicyTargetType, ringbuffer::RingBuffer,
	},
	ring::Ring,
};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	bulk_insert::{
		RingBufferInsertResult,
		builder::{
			ValidationMode, Writer,
			checks::{Checked, Checks, check_rows, enforce_write_policies, stamp},
			table::resolve_namespace,
		},
		storage::ringbuffer::PendingRingBufferInsert,
		validation::{CoercedRows, coerce_rows},
	},
	partition::resolve_partitions,
	transaction::operation::ringbuffer::save_ring,
	vm::instruction::dml::{
		columns::{intern_dictionary_columns, row_partitions, sumtype_variant_tags},
		ringbuffer_insert::insert_ringbuffer_chunks,
		time::RowTime,
	},
};

pub(crate) fn execute_ringbuffer_insert<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	pending: &PendingRingBufferInsert,
) -> Result<RingBufferInsertResult, ValueError> {
	let catalog = writer.catalog;
	let (namespace, ringbuffer) = resolve_ringbuffer(catalog, txn, pending)?;
	let shape = catalog.get_or_create_ringbuffer_shape(&mut Transaction::Command(txn), &ringbuffer)?;
	let coerced = coerce_rows(
		&pending.rows,
		&pending.batches,
		&ringbuffer.columns,
		false,
		&ringbuffer.name,
		&writer.coercer,
	)?;
	let rows = pending.row_count();
	let inserted = if rows == 0 {
		0
	} else {
		insert_ringbuffer_rows::<V>(writer, txn, &namespace, &ringbuffer, &shape, coerced)?
	};
	Ok(RingBufferInsertResult {
		namespace: pending.namespace.clone(),
		ringbuffer: pending.ringbuffer.clone(),
		inserted,
	})
}

#[inline]
fn resolve_ringbuffer(
	catalog: &Catalog,
	txn: &mut CommandTransaction,
	pending: &PendingRingBufferInsert,
) -> Result<(Namespace, RingBuffer), ValueError> {
	let namespace = resolve_namespace(catalog, txn, &pending.namespace)?;
	let ringbuffer = catalog
		.find_ringbuffer_by_name(&mut Transaction::Command(txn), namespace.id(), &pending.ringbuffer)?
		.ok_or_else(|| -> ValueError {
			CatalogError::NotFound {
				kind: CatalogObjectKind::RingBuffer,
				namespace: pending.namespace.to_string(),
				name: pending.ringbuffer.to_string(),
				fragment: Fragment::None,
			}
			.into()
		})?;
	Ok((namespace, ringbuffer))
}

fn insert_ringbuffer_rows<V: ValidationMode>(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	namespace: &Namespace,
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	coerced: CoercedRows,
) -> Result<u64, ValueError> {
	let catalog = writer.catalog;
	enforce_write_policies(
		writer,
		txn,
		namespace,
		&ringbuffer.name,
		PolicyTargetType::RingBuffer,
		&ringbuffer.columns,
		&coerced.rows,
	)?;
	let variant_tags = sumtype_variant_tags(catalog, &mut Transaction::Command(txn), &ringbuffer.columns)?;
	let Checked {
		mut cast,
		..
	} = check_rows::<V>(
		&Checks {
			name: &ringbuffer.name,
			columns: &ringbuffer.columns,
			auto_increment: false,
			series: None,
			sumtype: None,
			time: &ringbuffer.time,
			variant_tags: &variant_tags,
		},
		coerced,
	)?;
	intern_dictionary_columns(catalog, &mut Transaction::Command(txn), &ringbuffer.columns, None, &mut cast)?;
	let built: Vec<_> = (0..cast.len())
		.map(|row| {
			let mut builder = shape.allocate_ringbuffer();
			cast.write(shape, row, &mut builder);
			builder
		})
		.collect();

	let batch = row_partitions(&ringbuffer.columns, &ringbuffer.partition_by, cast.rows());
	let mut verified = HashMap::new();
	resolve_partitions(
		&mut Transaction::Command(txn),
		ObjectId::ringbuffer(ringbuffer.id),
		&batch.distinct,
		&mut verified,
	)?;
	let now = writer.now;
	let times = RowTime::new(&ringbuffer.name, &ringbuffer.time, shape);
	let mut entries = Vec::with_capacity(built.len());
	for mut builder in built.into_iter() {
		stamp(&mut builder, &times, now)?;
		entries.push(builder.freeze_bytes());
	}

	let mut ring = Ring::new(ringbuffer.capacity);
	let inserted = insert_ringbuffer_chunks(
		catalog,
		&mut Transaction::Command(txn),
		ringbuffer,
		shape,
		&entries,
		&batch.rows,
		&mut ring,
		None,
	)?;
	save_ring(catalog, &mut Transaction::Command(txn), ringbuffer, &ring)?;
	Ok(inserted)
}
