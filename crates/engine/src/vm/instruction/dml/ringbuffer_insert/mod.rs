// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	layout::RowLayout,
	ringbuffer::EncodedRingBufferRow,
	shape::RowShape,
	view::Row,
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, ringbuffer_not_found},
		query::column_not_found,
	},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			object::ObjectId,
			policy::{DataOp, PolicyTargetType},
			ringbuffer::RingBuffer,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedRingBuffer, object::ResolvedObject},
	},
	ring::Ring,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::nodes::mutate::InsertRingBufferNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	reifydb_assertions, return_error,
	value::{Value, identity::IdentityId, partition::Partition, row_number::RowNumber},
};
use tracing::instrument;

use super::{
	coerce::InputFragments,
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions, sumtype_variant_tags,
	},
	context::RingBufferTarget,
	input::{DmlInput, unknown_column},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
};
use crate::{
	partition::resolve_partitions,
	policy::PolicyEvaluator,
	transaction::operation::ringbuffer::{RingBufferOperations, place_ring_rows, reserve_ring_rows, save_ring},
	vm::{
		instruction::{dml::time::RowTime, result::result_rows},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, query_budget},
		},
	},
};

#[instrument(name = "mutate::ringbuffer::insert", level = "trace", skip_all)]
pub(crate) fn insert_ringbuffer(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertRingBufferNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_insert_ringbuffer(services, txn, plan, params, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct RingBufferInsertWrite {
	namespace: Namespace,
	ringbuffer: RingBuffer,
	shape: RowShape,
	context: Arc<QueryContext>,
	fragments: InputFragments,
	ring: Ring,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_insert_ringbuffer(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertRingBufferNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, RingBufferInsertWrite), ValueError> {
	let InsertRingBufferNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, ringbuffer, shape) = resolve_insert_ringbuffer_target_and_shape(services, txn, &target)?;
	let target_data = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context =
		build_insert_ringbuffer_query_context(services, &target_data, &params, symbols, caller, statement);
	let fragments = InputFragments::of(&input);
	let input_context = context.clone();
	let input_node = compile(*input, txn, input_context)?;
	let input = DmlInput::new(input_node, (*context).clone());

	let ring = Ring::new(ringbuffer.capacity);
	let write = RingBufferInsertWrite {
		namespace,
		ringbuffer,
		shape,
		context,
		fragments,
		ring,
		returning,
		caller,
	};
	Ok((input, write))
}

impl RingBufferInsertWrite {
	pub(crate) fn write(
		mut self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = RingBufferTarget {
			namespace: &self.namespace,
			ringbuffer: &self.ringbuffer,
		};
		let has_returning = self.returning.is_some();
		let (inserted_count, returned_rows) = drive_ringbuffer_insert(
			services,
			txn,
			symbols,
			&target_data,
			&self.shape,
			&self.context,
			layout,
			rows,
			&self.fragments,
			has_returning,
			&mut self.ring,
		)?;

		finalize_ringbuffer_insert(
			services,
			txn,
			&target_data,
			&self.shape,
			symbols,
			&self.returning,
			&self.ring,
			returned_rows,
			inserted_count,
			self.caller,
		)
	}
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn drive_ringbuffer_insert(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
	target_data: &RingBufferTarget<'_>,
	shape: &RowShape,
	context: &Arc<QueryContext>,
	layout: &RowLayout,
	input: &[Row],
	fragments: &InputFragments,
	has_returning: bool,
	ring: &mut Ring,
) -> Result<(u64, Vec<(RowNumber, EncodedBytes)>), ValueError> {
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	if input.is_empty() {
		return Ok((0, returned_rows));
	}
	let insert = InsertInput {
		services,
		symbols,
		target: target_data,
		shape,
		context,
		fragments,
		layout,
		rows: input,
	};
	let (rows, partitions) = insert.encode(txn)?;
	let returned = has_returning.then_some(&mut returned_rows);
	let inserted_count = insert_ringbuffer_chunks(
		&services.catalog,
		txn,
		target_data.ringbuffer,
		shape,
		&rows,
		&partitions,
		ring,
		returned,
	)?;
	Ok((inserted_count, returned_rows))
}

struct InsertInput<'a> {
	services: &'a Arc<Services>,
	symbols: &'a SymbolTable,
	target: &'a RingBufferTarget<'a>,
	shape: &'a RowShape,
	context: &'a QueryContext,
	fragments: &'a InputFragments,
	layout: &'a RowLayout,
	rows: &'a [Row],
}

impl InsertInput<'_> {
	fn encode(&self, transaction: &mut Transaction<'_>) -> Result<(Vec<EncodedBytes>, Vec<Partition>), ValueError> {
		self.enforce_policies(transaction)?;
		self.refuse_unknown_columns()?;
		let cast = self.cast_rows(transaction)?;
		let partitions = self.resolve_row_partitions(transaction, &cast)?;
		let encoded = self.encode_rows(&cast)?;
		Ok((encoded, partitions))
	}

	fn enforce_policies(&self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let evaluator = PolicyEvaluator::new(self.services, self.symbols);
		let compiled = evaluator.compile_write_policies(
			transaction,
			self.target.namespace.name(),
			&self.target.ringbuffer.name,
			DataOp::Insert,
			PolicyTargetType::RingBuffer,
		)?;
		let Some(compiled) = &compiled else {
			return Ok(());
		};
		let policies = evaluator.bind_rows(compiled, self.layout, transaction.identity(), false);
		for row in self.rows {
			policies.enforce(row)?;
		}
		Ok(())
	}

	fn refuse_unknown_columns(&self) -> Result<(), ValueError> {
		let columns = &self.target.ringbuffer.columns;
		if let Some(unknown) = unknown_column(self.layout, |name| columns.iter().any(|c| c.name == name)) {
			return_error!(column_not_found(self.fragments.column(unknown)));
		}
		Ok(())
	}

	fn cast_rows(&self, transaction: &mut Transaction<'_>) -> Result<CastRows, ValueError> {
		let catalog = &self.services.catalog;
		let columns = &self.target.ringbuffer.columns;
		let variant_tags = sumtype_variant_tags(catalog, transaction, columns)?;
		let pipeline = ColumnPipeline {
			columns,
			sequences: None,
			series_key: None,
			fragments: self.fragments,
			context: self.context,
			variant_tags: &variant_tags,
		};
		let slots = input_slots(self.layout, columns);
		let mut cast = CastRows::default();
		for row in self.rows {
			pipeline.cast_row(row, &slots, &mut cast)?;
		}
		intern_dictionary_columns(catalog, transaction, columns, pipeline.series_key, &mut cast)?;
		Ok(cast)
	}

	fn resolve_row_partitions(
		&self,
		transaction: &mut Transaction<'_>,
		cast: &CastRows,
	) -> Result<Vec<Partition>, ValueError> {
		let ringbuffer = self.target.ringbuffer;
		let partitions = row_partitions(
			&self.services.catalog,
			transaction,
			&ringbuffer.columns,
			&ringbuffer.partition_by,
			cast.rows(),
		)?;
		let object = ObjectId::ringbuffer(ringbuffer.id);
		resolve_partitions(transaction, object, &partitions.distinct, &mut HashSet::new())?;
		Ok(partitions.rows)
	}

	fn encode_rows(&self, cast: &CastRows) -> Result<Vec<EncodedBytes>, ValueError> {
		let shape = self.shape;
		let now = self.services.runtime_context.clock.now();
		let times = RowTime::new(&self.target.ringbuffer.name, &self.target.ringbuffer.time, shape);
		let mut rows = Vec::with_capacity(cast.len());
		for index in 0..cast.len() {
			let mut row = shape.allocate_ringbuffer();
			cast.write(shape, index, &mut row);
			row.set_timestamps(now, now);
			if let Some(time) = times.inserted(&row, now)? {
				row.set_time(time);
			}
			rows.push(row.freeze_bytes());
		}
		Ok(rows)
	}
}

pub(crate) fn insert_ringbuffer_chunks(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	ringbuffer: &RingBuffer,
	shape: &RowShape,
	rows: &[EncodedBytes],
	partitions: &[Partition],
	ring: &mut Ring,
	mut returned: Option<&mut Vec<(RowNumber, EncodedBytes)>>,
) -> Result<u64, ValueError> {
	let mut start = 0;
	while start < rows.len() {
		let mut held: Vec<(Option<Partition>, Vec<usize>)> = Vec::new();
		let mut slot_of: HashMap<Option<Partition>, usize> = HashMap::new();
		let mut end = start;
		while end < rows.len() {
			let partition = partitions.get(end).cloned();
			let index = *slot_of.entry(partition.clone()).or_insert_with(|| {
				held.push((partition, Vec::new()));
				held.len() - 1
			});
			let members = &mut held[index].1;
			if members.len() as u64 >= ringbuffer.capacity {
				break;
			}
			members.push(end - start);
			end += 1;
		}

		let count = end - start;
		let first = reserve_ring_rows(catalog, txn, ringbuffer, count)?;
		let mut ids = vec![RowNumber(0); count];
		let mut evicted = vec![None; count];
		let mut stamped: Vec<EncodedBytes> = rows[start..end].to_vec();
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = held
			.iter()
			.map(|(partition, members)| {
				(
					partition.clone(),
					members.iter().map(|&offset| RowNumber(first + offset as u64)).collect(),
				)
			})
			.collect();
		let placed = place_ring_rows(catalog, txn, ringbuffer, ring, &requests)?;
		for ((_, members), placements) in held.iter().zip(placed) {
			for (&offset, placement) in members.iter().zip(placements) {
				ids[offset] = placement.row;
				evicted[offset] = placement.evicted;
				let mut row = EncodedRingBufferRow::from(stamped[offset].clone()).thaw();
				row.set_sequence(placement.row.0);
				stamped[offset] = row.freeze_bytes();
			}
		}

		let chunk_partitions = partitions.get(start..end).unwrap_or_default();
		let stored = txn.write_ringbuffer(ringbuffer, shape, chunk_partitions, &ids, &stamped, &evicted)?;
		if let Some(returned) = returned.as_mut() {
			returned.extend(ids.iter().copied().zip(stored));
		}
		start = end;
	}
	Ok(rows.len() as u64)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn finalize_ringbuffer_insert(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target_data: &RingBufferTarget<'_>,
	shape: &RowShape,
	symbols: &SymbolTable,
	returning: &Option<Vec<Expression>>,
	ring: &Ring,
	returned_rows: Vec<(RowNumber, EncodedBytes)>,
	inserted_count: u64,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let ringbuffer = target_data.ringbuffer;
	save_ring(&services.catalog, txn, ringbuffer, ring)?;

	reifydb_assertions! {
		let returning_rows_match = returning.is_none() || returned_rows.len() as u64 == inserted_count;
		assert!(
			returning_rows_match,
			"ringbuffer insert with a RETURNING clause must capture one stored row per inserted row \
			 so the returned batch reflects every insert; captured {} rows but inserted {}",
			returned_rows.len(),
			inserted_count
		);
	}

	let Some(returning_exprs) = returning else {
		return insert_ringbuffer_result(target_data, inserted_count);
	};
	let posts = same_shape_images(shape, returned_rows);
	let images = image_rows(&services.catalog, txn, shape, &ringbuffer.columns, posts, PreImage::Absent)?;
	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	evaluate_returning(services, symbols, returning_exprs, images, caller, &statement)
}

#[inline]
fn resolve_insert_ringbuffer_target_and_shape(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedRingBuffer,
) -> Result<(Namespace, RingBuffer, RowShape), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let ringbuffer_name = target.name();
	let Some(ringbuffer) = services.catalog.find_ringbuffer_by_name(txn, namespace.id(), ringbuffer_name)? else {
		let fragment = Fragment::internal(target.name());
		return_error!(ringbuffer_not_found(fragment.clone(), namespace_name, ringbuffer_name));
	};
	let shape = services.catalog.get_or_create_ringbuffer_shape(txn, &ringbuffer)?;
	Ok((namespace, ringbuffer, shape))
}

#[inline]
fn build_insert_ringbuffer_query_context(
	services: &Arc<Services>,
	target: &RingBufferTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> Arc<QueryContext> {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let rb_ident = Fragment::internal(target.ringbuffer.name.clone());
	let resolved_rb = ResolvedRingBuffer::new(rb_ident, resolved_namespace, target.ringbuffer.clone());
	Arc::new(QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::RingBuffer(resolved_rb)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	})
}

#[inline]
fn insert_ringbuffer_result(target: &RingBufferTarget<'_>, inserted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "ringbuffer", "inserted"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.ringbuffer.name.clone()),
			Value::Uint64(inserted),
		]],
	)
}

#[cfg(all(test, reifydb_assertions))]
mod tests;
