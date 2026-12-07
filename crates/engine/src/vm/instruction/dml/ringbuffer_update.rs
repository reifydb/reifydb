// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	ringbuffer::{EncodedRingBufferRow, EncodedRingBufferRowBuilder},
	shape::RowShape,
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
use reifydb_policy::enforce::CompiledWritePolicies;
use reifydb_rql::nodes::mutate::UpdateRingBufferNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{
		Value,
		identity::IdentityId,
		row_number::RowNumber,
		system_columns::{self, row_numbers, user_columns},
	},
};

use super::{
	coerce::InputFragments,
	columns::{ColumnPipeline, input_views, intern_dictionary_columns, sumtype_variant_tags},
	context::RingBufferTarget,
	event_time::reject_event_time_assignment,
	returning::{decode_returning_dictionaries, decode_rows_to_columns, evaluate_returning, with_pre_image},
	table_insert::cast_partitions,
};
use crate::{
	policy::PolicyEvaluator,
	transaction::operation::ringbuffer::{RingBufferOperations, ringbuffer_key},
	vm::{
		instruction::dml::time::{RowTime, populator_index},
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
	let mut input_node = compile(*input, txn, Arc::new(context.clone()));
	input_node.initialize(txn, &context)?;

	let mut updated_count = 0u64;
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let mut pre_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let has_returning = returning.is_some();
	let variant_tags = sumtype_variant_tags(&services.catalog, txn, &ringbuffer.columns)?;
	let pipeline = ColumnPipeline {
		columns: &ringbuffer.columns,
		sequences: None,
		series_key: None,
		fragments: &fragments,
		context: &context,
		variant_tags: &variant_tags,
	};
	let populator = populator_index(&ringbuffer.time, &shape);

	let evaluator = PolicyEvaluator::new(services, symbols);
	let mut policies: Option<Option<CompiledWritePolicies>> = None;
	let mut mutable_context = context.clone();
	while let Some(columns) = input_node.next(txn, &mut mutable_context)? {
		if columns.num_rows() == 0 {
			continue;
		}
		if policies.is_none() {
			policies = Some(evaluator.compile_write_policies(
				txn,
				namespace.name(),
				&ringbuffer.name,
				DataOp::Update,
				PolicyTargetType::RingBuffer,
			)?);
		}
		let compiled = policies.as_ref().and_then(Option::as_ref);
		if let Some(compiled) = compiled {
			evaluator.enforce_compiled(compiled, txn.identity(), &columns)?;
		}
		if let Some((unknown, _)) = user_columns(&columns)
			.find(|(field, _)| !ringbuffer.columns.iter().any(|c| &c.name == field.name()))
		{
			return_error!(column_not_found(fragments.column(unknown.name())));
		}
		if row_numbers(&columns)?.is_empty() {
			return_error!(engine::missing_row_number_column());
		}
		let row_numbers = row_numbers(&columns)?;
		let sidecar_partitions = system_columns::partitions(&columns)?;
		let old_row_keys: Vec<TaggedKey> = row_numbers
			.iter()
			.enumerate()
			.map(|(row_idx, &row_number)| {
				ringbuffer_key(&ringbuffer, sidecar_partitions.get(row_idx).copied(), row_number)
			})
			.collect();
		let old_rows: Vec<EncodedBytes> = txn
			.get(&old_row_keys)?
			.into_iter()
			.map(|row| row.expect("bytes must exist for update").bytes)
			.collect();
		enforce_old_row_policies(
			services,
			symbols,
			txn,
			&target_data,
			&shape,
			row_numbers,
			&old_rows,
			compiled,
		)?;
		let inputs = input_views(&columns, &ringbuffer.columns)?;
		let mut batches = [pipeline.cast_target_columns(&inputs, columns.num_rows(), None)?];
		intern_dictionary_columns(&services.catalog, txn, pipeline.columns, pipeline.series_key, &mut batches)?;
		let mut built: Vec<EncodedRingBufferRowBuilder> =
			(0..columns.num_rows()).map(|_| shape.allocate_ringbuffer()).collect();
		batches[0].write(&shape, &mut built)?;
		let now = services.runtime_context.clock.now();
		let times = RowTime::new(
			&ringbuffer.name,
			&ringbuffer.time,
			&shape,
			populator.map(|index| batches[0].view(index)).transpose()?,
		);

		let new_partitions = cast_partitions(&ringbuffer.columns, &ringbuffer.partition_by, &batches[0])?.rows;
		let mut ids = Vec::with_capacity(row_numbers.len());
		let mut update_partitions = Vec::new();
		let mut rows = Vec::with_capacity(row_numbers.len());
		let mut pres = Vec::with_capacity(row_numbers.len());
		for (row_idx, (mut builder, &row_number)) in built.into_iter().zip(row_numbers.iter()).enumerate() {
			let partition = if sidecar_partitions.is_empty() {
				None
			} else {
				Some(sidecar_partitions[row_idx])
			};
			let pre_row = old_rows[row_idx].clone();
			let old_row = EncodedRingBufferRow::view(&old_rows[row_idx]);
			let old_created_at = old_row.created_at();
			let old_time = old_row.time();
			builder.set_timestamps(old_created_at, now);
			builder.set_sequence(old_row.sequence());
			if let Some(time) = times.updated(row_idx, builder.as_slice(), old_time)? {
				builder.set_time(time);
			}
			let row = builder.freeze_bytes();

			if !ringbuffer.partition_by.is_empty() {
				if Some(new_partitions[row_idx]) != partition {
					return Err(PartitionError::ImmutablePartitionColumn {
						object: ObjectId::ringbuffer(ringbuffer.id),
					}
					.into());
				}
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
		updated_count += ids.len() as u64;
	}

	if let Some(returning_exprs) = &returning {
		let columns = decode_rows_to_columns(&shape, &returned_rows)?;
		let columns = decode_returning_dictionaries(services, txn, &ringbuffer.columns, columns)?;
		let pre_columns = decode_rows_to_columns(&shape, &pre_rows)?;
		let pre_columns = decode_returning_dictionaries(services, txn, &ringbuffer.columns, pre_columns)?;
		let columns = with_pre_image(columns, &pre_columns)?;
		return evaluate_returning(
			services,
			symbols,
			returning_exprs,
			columns,
			caller,
			&txn.context().statement,
		);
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

fn enforce_old_row_policies(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	txn: &mut Transaction<'_>,
	target: &RingBufferTarget<'_>,
	shape: &RowShape,
	row_numbers: &[RowNumber],
	rows: &[EncodedBytes],
	compiled: Option<&CompiledWritePolicies>,
) -> Result<(), ValueError> {
	let Some(compiled) = compiled.filter(|compiled| compiled.reads_row()) else {
		return Ok(());
	};
	let ringbuffer = target.ringbuffer;
	let old_rows: Vec<(RowNumber, EncodedBytes)> = row_numbers.iter().copied().zip(rows.iter().cloned()).collect();
	let old_columns = decode_rows_to_columns(shape, &old_rows)?;
	let old_columns = decode_returning_dictionaries(services, txn, &ringbuffer.columns, old_columns)?;
	PolicyEvaluator::new(services, symbols).enforce_compiled_row_dependent(compiled, txn.identity(), &old_columns)
}

#[inline]
fn update_ringbuffer_result(namespace: &str, ringbuffer: &str, updated: u64) -> Result<RecordBatch, ValueError> {
	single_row([
		("namespace", Value::Utf8(namespace.to_string())),
		("ringbuffer", Value::Utf8(ringbuffer.to_string())),
		("updated", Value::Uint64(updated)),
	])
}
