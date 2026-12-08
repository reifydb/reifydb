// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	ringbuffer::EncodedRingBufferRow,
};
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, ringbuffer_not_found},
		engine,
		query::column_not_found,
	},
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
	key::any::TaggedKey,
	partition::PartitionError,
	value::batch::single_row,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::mutate::UpdateRingBufferNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId, row_number::RowNumber},
};

use super::{
	coerce::InputFragments,
	columns::{
		CastRows, ColumnPipeline, input_slots, intern_dictionary_columns, row_partitions, sumtype_variant_tags,
	},
	context::RingBufferTarget,
	event_time::reject_event_time_assignment,
	input::{RowAddress, drain_rows, unknown_column},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
};
use crate::{
	policy::PolicyEvaluator,
	transaction::operation::ringbuffer::{RingBufferOperations, ringbuffer_key},
	vm::{
		instruction::dml::time::RowTime,
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

pub(crate) fn update_ringbuffer(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: UpdateRingBufferNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let UpdateRingBufferNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, ringbuffer) = resolve_update_ringbuffer_target(services, txn, &target)?;
	reject_event_time_assignment("ring buffer", &namespace, &ringbuffer.name, &ringbuffer.time, &input)?;
	let shape = services.catalog.get_or_create_ringbuffer_shape(txn, &ringbuffer)?;
	let target_data = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let context = build_update_ringbuffer_query_context(
		services,
		&target_data,
		&params,
		symbols,
		caller,
		txn.context().statement,
	);

	let fragments = InputFragments::of(&input);
	let mut input_node = compile(*input, txn, Arc::new(context.clone()))?;
	let input = drain_rows(&mut input_node, txn, &context)?;
	let layout = input_node.layout();
	let has_returning = returning.is_some();
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let mut pre_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let mut updated_count = 0u64;
	if !input.is_empty() {
		let evaluator = PolicyEvaluator::new(services, symbols);
		let compiled = evaluator.compile_write_policies(
			txn,
			namespace.name(),
			&ringbuffer.name,
			DataOp::Update,
			PolicyTargetType::RingBuffer,
		)?;
		if let Some(compiled) = &compiled {
			let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
			for row in &input {
				policies.enforce(row)?;
			}
		}
		if let Some(unknown) = unknown_column(layout, |name| ringbuffer.columns.iter().any(|c| c.name == name))
		{
			return_error!(column_not_found(fragments.column(unknown)));
		}
		let address = RowAddress::of(layout);
		if !address.has_row_number() {
			return_error!(engine::missing_row_number_column());
		}
		let mut row_numbers = Vec::with_capacity(input.len());
		let mut sidecar_partitions = Vec::with_capacity(input.len());
		for row in &input {
			row_numbers.push(address.row_number(row)?);
			sidecar_partitions.push(address.partition(row)?);
		}
		let old_row_keys: Vec<TaggedKey> = row_numbers
			.iter()
			.zip(&sidecar_partitions)
			.map(|(&row_number, &partition)| ringbuffer_key(&ringbuffer, partition, row_number))
			.collect();
		let old_rows: Vec<EncodedBytes> = txn
			.get(&old_row_keys)?
			.into_iter()
			.map(|row| row.expect("bytes must exist for update").bytes)
			.collect();
		if let Some(compiled) = compiled.as_ref().filter(|compiled| compiled.reads_row()) {
			let olds = same_shape_images(&shape, row_numbers.iter().copied().zip(old_rows.iter().cloned()));
			let images = image_rows(
				&services.catalog,
				txn,
				&shape,
				&ringbuffer.columns,
				olds,
				PreImage::Omitted,
			)?;
			let policies = evaluator.bind_rows(compiled, &images.layout, txn.identity(), true);
			for row in &images.rows {
				policies.enforce(row)?;
			}
		}
		let variant_tags = sumtype_variant_tags(&services.catalog, txn, &ringbuffer.columns)?;
		let pipeline = ColumnPipeline {
			columns: &ringbuffer.columns,
			sequences: None,
			series_key: None,
			fragments: &fragments,
			context: &context,
			variant_tags: &variant_tags,
		};
		let slots = input_slots(layout, &ringbuffer.columns);
		let mut cast = CastRows::default();
		for row in &input {
			pipeline.cast_row(row, &slots, &mut cast)?;
		}
		intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut cast)?;
		let now = services.runtime_context.clock.now();
		let times = RowTime::new(&ringbuffer.name, &ringbuffer.time, &shape);
		let new_partitions = row_partitions(&ringbuffer.columns, &ringbuffer.partition_by, cast.rows()).rows;
		let mut ids = Vec::with_capacity(row_numbers.len());
		let mut update_partitions = Vec::new();
		let mut rows = Vec::with_capacity(row_numbers.len());
		let mut pres = Vec::with_capacity(row_numbers.len());
		for (row_idx, &row_number) in row_numbers.iter().enumerate() {
			let mut builder = shape.allocate_ringbuffer();
			cast.write(&shape, row_idx, &mut builder);
			let partition = sidecar_partitions[row_idx];
			let pre_row = old_rows[row_idx].clone();
			let old_row = EncodedRingBufferRow::view(&old_rows[row_idx]);
			let old_created_at = old_row.created_at();
			let old_time = old_row.time();
			builder.set_timestamps(old_created_at, now);
			builder.set_sequence(old_row.sequence());
			if let Some(time) = times.updated(builder.as_slice(), old_time)? {
				builder.set_time(time);
			}
			let row = builder.freeze_bytes();
			if !ringbuffer.partition_by.is_empty() && Some(new_partitions[row_idx]) != partition {
				return Err(PartitionError::ImmutablePartitionColumn {
					object: ObjectId::ringbuffer(ringbuffer.id),
				}
				.into());
			}
			if has_returning {
				pre_rows.push((row_number, pre_row.clone()));
			}
			ids.push(row_number);
			update_partitions.extend(partition);
			rows.push(row);
			pres.push(pre_row);
		}
		let stored = txn.update_ringbuffer(&ringbuffer, &update_partitions, &ids, &rows, &pres)?;
		if has_returning {
			returned_rows.extend(ids.iter().copied().zip(stored));
		}
		updated_count = ids.len() as u64;
	}

	if let Some(returning_exprs) = &returning {
		let posts = same_shape_images(&shape, returned_rows);
		let pres = same_shape_images(&shape, pre_rows);
		let images =
			image_rows(&services.catalog, txn, &shape, &ringbuffer.columns, posts, PreImage::Stored(pres))?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}
	update_ringbuffer_result(namespace.name(), &ringbuffer.name, updated_count)
}

#[inline]
fn resolve_update_ringbuffer_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedRingBuffer,
) -> Result<(Namespace, RingBuffer), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let ringbuffer_name = target.name();
	let Some(ringbuffer) = services.catalog.find_ringbuffer_by_name(txn, namespace.id(), ringbuffer_name)? else {
		let fragment = Fragment::internal(target.name());
		return_error!(ringbuffer_not_found(fragment.clone(), namespace_name, ringbuffer_name));
	};
	Ok((namespace, ringbuffer))
}

#[inline]
fn build_update_ringbuffer_query_context(
	services: &Arc<Services>,
	target: &RingBufferTarget<'_>,
	params: &Params,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> QueryContext {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let rb_ident = Fragment::internal(target.ringbuffer.name.clone());
	let resolved_rb = ResolvedRingBuffer::new(rb_ident, resolved_namespace, target.ringbuffer.clone());
	QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::RingBuffer(resolved_rb)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: params.clone(),
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	}
}

#[inline]
fn update_ringbuffer_result(namespace: &str, ringbuffer: &str, updated: u64) -> Result<RecordBatch, ValueError> {
	single_row([
		("namespace", Value::Utf8(namespace.to_string())),
		("ringbuffer", Value::Utf8(ringbuffer.to_string())),
		("updated", Value::Uint64(updated)),
	])
}
