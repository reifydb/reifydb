// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod dedup;
pub(crate) mod encode;

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_codec::row::bytes::RowBuilder;
use reifydb_core::{
	error::diagnostic::catalog::{namespace_not_found, queue_not_found},
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			namespace::Namespace,
			queue::Queue,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedQueue, object::ResolvedObject},
	},
	value::batch::single_row,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::nodes::mutate::InsertQueueNode;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, identity::IdentityId},
};
use tracing::instrument;

use crate::{
	transaction::operation::queue::{QueueInsertRow, QueueOperations},
	vm::{
		instruction::dml::{
			coerce::InputFragments,
			queue_insert::{
				dedup::{
					Outcome, ReturnedRow, deduplication_record, project_returning,
					resolve_duplicates,
				},
				encode::validate_and_encode_input_rows,
			},
		},
		services::Services,
		volcano::{
			compile::compile,
			query::{QueryContext, QueryNode, query_budget},
		},
	},
};

pub(crate) struct QueueTarget<'a> {
	namespace: &'a Namespace,
	queue: &'a Queue,
}

#[instrument(name = "mutate::queue::insert", level = "trace", skip_all)]
pub(crate) fn insert_queue(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertQueueNode,
	symbols: &mut SymbolTable,
	caller: IdentityId,
) -> Result<RecordBatch, ValueError> {
	let InsertQueueNode {
		input,
		target,
		has_deduplication,
		has_not_before,
		returning,
	} = plan;

	let (namespace, queue) = resolve_insert_queue_target(services, txn, &target)?;
	let shape = services.catalog.get_or_create_queue_shape(txn, &queue)?;
	let target_data = QueueTarget {
		namespace: &namespace,
		queue: &queue,
	};

	let context =
		build_insert_queue_query_context(services, &target_data, symbols, caller, txn.context().statement);
	let fragments = InputFragments::of(&input);
	let mut input_node = compile(*input, txn, context.clone());
	input_node.initialize(txn, &context)?;

	let pending = validate_and_encode_input_rows(
		services,
		txn,
		&target_data,
		&shape,
		&context,
		symbols,
		&mut input_node,
		&fragments,
		has_deduplication,
		has_not_before,
	)?;

	if pending.is_empty() {
		return insert_queue_result(namespace.name(), &queue.name, 0, 0);
	}

	let now = services.runtime_context.clock.now();
	let outcomes = resolve_duplicates(txn, &queue, &pending, now)?;

	let fresh_count = outcomes.iter().filter(|outcome| matches!(outcome, Outcome::Fresh)).count();
	let duplicates = outcomes.len() - fresh_count;

	let row_numbers = if fresh_count == 0 {
		Vec::new()
	} else {
		services.catalog.next_row_number_batch_for_queue(txn, queue.id, fresh_count as u64)?
	};

	let mut assigned = row_numbers.into_iter();
	let mut records = Vec::new();
	let mut rows: Vec<QueueInsertRow> = Vec::with_capacity(fresh_count);
	let mut returned: Vec<ReturnedRow> = Vec::with_capacity(outcomes.len());

	for (item, outcome) in pending.iter().zip(outcomes.into_iter()) {
		match outcome {
			Outcome::Fresh => {
				let row_number = assigned.next().expect("a row number per fresh item");
				if let Some(key) = &item.deduplication_key {
					records.push(deduplication_record(&queue, key, row_number, now));
				}
				rows.push(QueueInsertRow {
					row_number,
					partition: item.placement.partition,
					key_hash: item.placement.key_hash,
					not_before: item.not_before.or(Some(now)),
					encoded: item.encoded.clone(),
				});
				returned.push(ReturnedRow {
					created: true,
					row_number,
					encoded: item.encoded.clone(),
				});
			}
			Outcome::Duplicate {
				row_number,
				encoded,
			} => returned.push(ReturnedRow {
				created: false,
				row_number,
				encoded: encoded.unwrap_or_else(|| shape.allocate_queue().freeze_bytes()),
			}),
			Outcome::DuplicateInBatch {
				origin,
			} => {
				let row_number = returned[origin].row_number;
				let encoded = returned[origin].encoded.clone();
				returned.push(ReturnedRow {
					created: false,
					row_number,
					encoded,
				});
			}
		}
	}

	txn.set(records)?;
	txn.insert_queue(&queue, &rows)?;

	if let Some(returning_exprs) = &returning {
		return project_returning(services, txn, symbols, &queue, &shape, returning_exprs, &returned, caller);
	}

	insert_queue_result(namespace.name(), &queue.name, fresh_count as u64, duplicates as u64)
}

#[inline]
fn resolve_insert_queue_target(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	target: &ResolvedQueue,
) -> Result<(Namespace, Queue), ValueError> {
	let namespace_name = target.namespace().name();
	let Some(namespace) = services.catalog.find_namespace_by_name(txn, namespace_name)? else {
		return_error!(namespace_not_found(Fragment::internal(namespace_name), namespace_name));
	};
	let queue_name = target.name();
	let Some(queue) = services.catalog.find_queue_by_name(txn, namespace.id(), queue_name)? else {
		return_error!(queue_not_found(target.identifier().clone(), namespace_name, queue_name));
	};
	Ok((namespace, queue))
}

#[inline]
fn build_insert_queue_query_context(
	services: &Arc<Services>,
	target: &QueueTarget<'_>,
	symbols: &SymbolTable,
	identity: IdentityId,
	statement: StatementContext,
) -> Arc<QueryContext> {
	let namespace_ident = Fragment::internal(target.namespace.name());
	let resolved_namespace = ResolvedNamespace::new(namespace_ident, target.namespace.clone());
	let queue_ident = Fragment::internal(target.queue.name.clone());
	let resolved_queue = ResolvedQueue::new(queue_ident, resolved_namespace, target.queue.clone());
	Arc::new(QueryContext {
		services: services.clone(),
		source: Some(ResolvedObject::Queue(resolved_queue)),
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: Params::None,
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement,
	})
}

#[inline]
fn insert_queue_result(
	namespace: &str,
	queue: &str,
	inserted: u64,
	duplicates: u64,
) -> Result<RecordBatch, ValueError> {
	single_row([
		("namespace", Value::Utf8(namespace.to_string())),
		("queue", Value::Utf8(queue.to_string())),
		("inserted", Value::Uint64(inserted)),
		("duplicates", Value::Uint64(duplicates)),
	])
}
