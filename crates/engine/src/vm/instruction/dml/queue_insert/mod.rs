// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod dedup;
pub(crate) mod encode;

use std::sync::Arc;

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, shape::RowShape, view::Row};
use reifydb_core::{
	error::diagnostic::catalog::{namespace_not_found, queue_not_found},
	expression::Expression,
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			id::buffer::QueueId,
			namespace::Namespace,
			queue::Queue,
		},
		resolved::{ResolvedNamespace, buffer::ResolvedQueue, object::ResolvedObject},
	},
	key::any::TaggedKey,
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::{nodes::mutate::InsertQueueNode, query::QueryPlan};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	return_error,
	value::{Value, datetime::DateTime, identity::IdentityId, row_number::RowNumber},
};
use tracing::instrument;

use crate::{
	transaction::operation::queue::{QueueInsertRow, QueueOperations},
	vm::{
		instruction::{
			dml::{
				coerce::InputFragments,
				input::DmlInput,
				queue_insert::{
					dedup::{
						Outcome, PendingItem, ReturnedRow, deduplication_record,
						project_returning, resolve_duplicates,
					},
					encode::validate_and_encode_input_rows,
				},
			},
			result::result_rows,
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
) -> Result<Variable, ValueError> {
	let (input, write) = prepare_insert_queue(services, txn, plan, symbols, caller)?;
	let (input_node, rows) = input.drain(txn)?;
	write.write(services, txn, symbols, input_node.layout(), &rows)
}

pub(crate) struct QueueInsertWrite {
	namespace: Namespace,
	queue: Queue,
	shape: RowShape,
	context: Arc<QueryContext>,
	fragments: InputFragments,
	has_deduplication: bool,
	has_not_before: bool,
	returning: Option<Vec<Expression>>,
	caller: IdentityId,
}

pub(crate) fn prepare_insert_queue(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	plan: InsertQueueNode,
	symbols: &SymbolTable,
	caller: IdentityId,
) -> Result<(DmlInput, QueueInsertWrite), ValueError> {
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

	let transaction_context = txn.context();
	let statement = transaction_context.statement;
	let context = build_insert_queue_query_context(services, &target_data, symbols, caller, statement);
	let fragments = InputFragments::of(&input);
	let input_node = compile_queue_input(*input, txn, &context)?;
	let input = DmlInput::new(input_node, (*context).clone());
	let write = QueueInsertWrite {
		namespace,
		queue,
		shape,
		context,
		fragments,
		has_deduplication,
		has_not_before,
		returning,
		caller,
	};
	Ok((input, write))
}

impl QueueInsertWrite {
	pub(crate) fn write(
		self,
		services: &Arc<Services>,
		txn: &mut Transaction<'_>,
		symbols: &mut SymbolTable,
		layout: &RowLayout,
		rows: &[Row],
	) -> Result<Variable, ValueError> {
		let target_data = QueueTarget {
			namespace: &self.namespace,
			queue: &self.queue,
		};
		let pending = validate_and_encode_input_rows(
			services,
			txn,
			&target_data,
			&self.shape,
			&self.context,
			symbols,
			layout,
			rows,
			&self.fragments,
			self.has_deduplication,
			self.has_not_before,
		)?;

		if pending.is_empty() {
			return insert_queue_result(&target_data, 0, 0);
		}

		let now = services.runtime_context.clock.now();
		let outcomes = resolve_duplicates(txn, &self.queue, &pending, now)?;
		let fresh = count_fresh(&outcomes);
		let duplicates = count_duplicates(&outcomes, fresh);
		let row_numbers = reserve_row_numbers(services, txn, self.queue.id, fresh)?;
		let writer = QueueWriter {
			queue: &self.queue,
			pending: &pending,
			now,
		};
		let writes = writer.build_writes(outcomes, row_numbers);

		txn.set(writes.records)?;
		txn.insert_queue(&self.queue, &writes.rows)?;

		let Some(returning_exprs) = &self.returning else {
			return insert_queue_result(&target_data, fresh, duplicates);
		};
		project_returning(
			services,
			txn,
			symbols,
			&self.queue,
			&self.shape,
			returning_exprs,
			&writes.returned,
			self.caller,
		)
	}
}

fn compile_queue_input(
	input: QueryPlan,
	transaction: &mut Transaction<'_>,
	context: &Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile(input, transaction, context.clone())
}

fn count_fresh(outcomes: &[Outcome]) -> usize {
	outcomes.iter().filter(|outcome| matches!(outcome, Outcome::Fresh)).count()
}

fn count_duplicates(outcomes: &[Outcome], fresh: usize) -> usize {
	outcomes.len() - fresh
}

fn reserve_row_numbers(
	services: &Services,
	transaction: &mut Transaction<'_>,
	queue: QueueId,
	fresh: usize,
) -> Result<Vec<RowNumber>, ValueError> {
	if fresh == 0 {
		return Ok(Vec::new());
	}
	services.catalog.next_row_number_batch_for_queue(transaction, queue, fresh as u64)
}

struct QueueWriter<'a> {
	queue: &'a Queue,
	pending: &'a [PendingItem],
	now: DateTime,
}

struct QueueWrites {
	records: Vec<(TaggedKey, EncodedBytes)>,
	rows: Vec<QueueInsertRow>,
	returned: Vec<ReturnedRow>,
}

impl QueueWriter<'_> {
	fn build_writes(&self, outcomes: Vec<Outcome>, row_numbers: Vec<RowNumber>) -> QueueWrites {
		let mut writes = QueueWrites {
			records: Vec::new(),
			rows: Vec::with_capacity(row_numbers.len()),
			returned: Vec::with_capacity(outcomes.len()),
		};
		let mut assigned = row_numbers.into_iter();
		for (item, outcome) in self.pending.iter().zip(outcomes) {
			match outcome {
				Outcome::Fresh => {
					let row_number = assigned.next().expect("a row number per fresh item");
					writes.add_fresh(self, item, row_number);
				}
				Outcome::Duplicate {
					row_number,
					encoded,
				} => writes.returned.push(ReturnedRow {
					created: false,
					row_number,
					encoded,
				}),
				Outcome::DuplicateInBatch {
					origin,
				} => writes.add_repeated(origin),
			}
		}
		writes
	}
}

impl QueueWrites {
	fn add_fresh(&mut self, writer: &QueueWriter<'_>, item: &PendingItem, row_number: RowNumber) {
		if let Some(key) = &item.deduplication_key {
			self.records.push(deduplication_record(writer.queue, key, row_number, writer.now));
		}
		self.rows.push(QueueInsertRow {
			row_number,
			partition: item.placement.partition.clone(),
			key_hash: item.placement.key_hash,
			not_before: item.not_before.or(Some(writer.now)),
			encoded: item.encoded.clone(),
		});
		self.returned.push(ReturnedRow {
			created: true,
			row_number,
			encoded: Some(item.encoded.clone()),
		});
	}

	fn add_repeated(&mut self, origin: usize) {
		let row_number = self.returned[origin].row_number;
		let encoded = self.returned[origin].encoded.clone();
		self.returned.push(ReturnedRow {
			created: false,
			row_number,
			encoded,
		});
	}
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
fn insert_queue_result(target: &QueueTarget<'_>, inserted: usize, duplicates: usize) -> Result<Variable, ValueError> {
	result_rows(
		&["namespace", "queue", "inserted", "duplicates"],
		vec![vec![
			Value::Utf8(target.namespace.name().to_string()),
			Value::Utf8(target.queue.name.to_string()),
			Value::Uint64(inserted as u64),
			Value::Uint64(duplicates as u64),
		]],
	)
}
