// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	error::diagnostic::{
		catalog::{namespace_not_found, ringbuffer_not_found},
		engine,
	},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			policy::{DataOp, PolicyTargetType},
			ringbuffer::RingBuffer,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedRingBuffer, object::ResolvedObject},
	},
	internal_err,
	ring::Ring,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{nodes::mutate::DeleteRingBufferNode, query::QueryPlan};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{
		Value, identity::IdentityId, partition::Partition, row_number::RowNumber, system_columns::SystemColumn,
	},
};

use super::{
	context::{RingBufferTarget, WriteExecCtx},
	input::{RowAddress, drain_rows},
	returning::{PreImage, evaluate_returning, image_rows, same_shape_images},
};
use crate::{
	policy::PolicyEvaluator,
	transaction::operation::ringbuffer::{
		RingBufferOperations, release_ring_rows, ring_rows_oldest_first, save_ring,
	},
	vm::{
		instruction::result::result_rows,
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

pub(crate) fn delete_ringbuffer(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: DeleteRingBufferNode,
	params: Params,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<Variable, ValueError> {
	let DeleteRingBufferNode {
		input,
		target,
		returning,
	} = plan;
	let (namespace, ringbuffer) = resolve_delete_ringbuffer_target(services, txn, &target)?;
	let resolved_source = build_delete_ringbuffer_resolved_source(&namespace, &ringbuffer);
	let target_data = RingBufferTarget {
		namespace: &namespace,
		ringbuffer: &ringbuffer,
	};
	let shape = services.catalog.get_or_create_ringbuffer_shape(txn, &ringbuffer)?;

	let exec = WriteExecCtx {
		services,
		symbols,
	};
	let rows_filter = if let Some(input_plan) = input {
		Some(collect_rows_for_ringbuffer_delete(
			&exec,
			txn,
			*input_plan,
			&target_data,
			&resolved_source,
			&params,
			caller,
		)?)
	} else {
		None
	};

	let (deleted_count, returned_rows) =
		delete_ringbuffer_rows(services, txn, &target_data, rows_filter, returning.is_some())?;

	if let Some(returning_exprs) = &returning {
		let posts = same_shape_images(&shape, returned_rows);
		let images = image_rows(&services.catalog, txn, &shape, &ringbuffer.columns, posts, PreImage::Same)?;
		let statement = txn.context().statement;
		return evaluate_returning(services, symbols, returning_exprs, images, caller, &statement);
	}
	delete_ringbuffer_result(namespace.name(), &ringbuffer.name, deleted_count)
}

#[inline]
fn resolve_delete_ringbuffer_target(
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
fn build_delete_ringbuffer_resolved_source(namespace: &Namespace, ringbuffer: &RingBuffer) -> Option<ResolvedObject> {
	let namespace_ident = Fragment::internal(namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, namespace.clone());
	let rb_ident = Fragment::internal(ringbuffer.name.clone());
	let resolved_rb = ResolvedRingBuffer::new(rb_ident, resolved_namespace, ringbuffer.clone());
	Some(ResolvedObject::RingBuffer(resolved_rb))
}

fn collect_rows_for_ringbuffer_delete(
	exec: &WriteExecCtx<'_>,
	txn: &mut Transaction<'_>,
	input_plan: QueryPlan,
	target: &RingBufferTarget<'_>,
	resolved_source: &Option<ResolvedObject>,
	params: &Params,
	caller: IdentityId,
) -> Result<Vec<(Option<Partition>, RowNumber)>, ValueError> {
	let mut seen = HashSet::new();
	let mut rows_to_delete = Vec::new();
	let partitioned = !target.ringbuffer.partition_by.is_empty();

	let batch_size = exec.services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64;
	let context = QueryContext {
		services: exec.services.clone(),
		source: resolved_source.clone(),
		batch_size,
		params: params.clone(),
		symbols: exec.symbols.clone(),
		identity: caller,
		memory: query_budget(exec.services),
		statement: txn.context().statement,
	};
	let mut input_node = compile(input_plan, txn, Arc::new(context.clone()))?;
	let rows = drain_rows(&mut input_node, txn, &context)?;
	if rows.is_empty() {
		return Ok(rows_to_delete);
	}
	let layout = input_node.layout();
	let evaluator = PolicyEvaluator::new(exec.services, exec.symbols);
	let compiled = evaluator.compile_write_policies(
		txn,
		target.namespace.name(),
		&target.ringbuffer.name,
		DataOp::Delete,
		PolicyTargetType::RingBuffer,
	)?;
	if let Some(compiled) = &compiled {
		let policies = evaluator.bind_rows(compiled, layout, txn.identity(), false);
		for row in &rows {
			policies.enforce(row)?;
		}
	}
	let address = RowAddress::of(layout);
	if !address.has_row_number() {
		return_error!(engine::missing_row_number_column());
	}
	if partitioned && !address.has_partition() {
		return internal_err!(
			"a delete from partitioned ring buffer {} got rows without their {} column",
			target.ringbuffer.name,
			SystemColumn::Partitions
		);
	}
	for row in &rows {
		let row = (address.partition(row)?, address.row_number(row)?);
		if seen.insert(row) {
			rows_to_delete.push(row);
		}
	}
	Ok(rows_to_delete)
}

fn delete_ringbuffer_rows(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &RingBufferTarget<'_>,
	rows_filter: Option<Vec<(Option<Partition>, RowNumber)>>,
	has_returning: bool,
) -> Result<(u64, Vec<(RowNumber, EncodedBytes)>), ValueError> {
	let ringbuffer = target.ringbuffer;
	let catalog = &services.catalog;
	let mut ring = Ring::new(ringbuffer.capacity);
	let mut grouped: Vec<(Option<Partition>, Vec<RowNumber>)> = Vec::new();
	let mut group_index: HashMap<Option<Partition>, usize> = HashMap::new();
	match rows_filter {
		Some(rows) => {
			for (partition, row) in rows {
				let index = *group_index.entry(partition).or_insert_with(|| {
					grouped.push((partition, Vec::new()));
					grouped.len() - 1
				});
				grouped[index].1.push(row);
			}
		}
		None => {
			for listed in catalog.list_ringbuffer_partitions(txn, ringbuffer.id.into())? {
				grouped.push((
					listed.partition,
					ring_rows_oldest_first(catalog, txn, ringbuffer, listed.partition)?,
				));
			}
		}
	}

	let mut deleted_count = 0u64;
	let mut returned_rows: Vec<(RowNumber, EncodedBytes)> = Vec::new();
	let released = release_ring_rows(catalog, txn, ringbuffer, &mut ring, &grouped)?;
	for ((partition, rows), removed) in grouped.into_iter().zip(released) {
		let (doomed, doomed_rows): (Vec<RowNumber>, Vec<EncodedBytes>) = rows
			.into_iter()
			.zip(removed)
			.filter_map(|(row, bytes)| bytes.map(|bytes| (row, bytes)))
			.unzip();
		let doomed_partitions: Vec<Partition> =
			partition.map(|partition| vec![partition; doomed.len()]).unwrap_or_default();
		txn.remove_from_ringbuffer(ringbuffer, &doomed_partitions, &doomed, &doomed_rows)?;
		deleted_count += doomed.len() as u64;
		if has_returning {
			returned_rows.extend(doomed.into_iter().zip(doomed_rows));
		}
	}
	save_ring(catalog, txn, ringbuffer, &ring)?;
	Ok((deleted_count, returned_rows))
}

#[inline]
fn delete_ringbuffer_result(namespace: &str, ringbuffer: &str, deleted: u64) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "ringbuffer", "deleted"],
		vec![vec![
			Value::Utf8(namespace.to_string()),
			Value::Utf8(ringbuffer.to_string()),
			Value::Uint64(deleted),
		]],
	)
}
