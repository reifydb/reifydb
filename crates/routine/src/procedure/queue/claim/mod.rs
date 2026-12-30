// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::queue::Queue;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		duration::Duration,
		partition::Partition,
		queue::claim_count::ClaimCount,
		row_number::RowNumber,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::{Span, field::Empty, instrument};

use crate::procedure::{
	identity::set_attribute::extract_args,
	queue::{
		claim::{columns::claimed_columns, lease::lease_due_items},
		refuse_durable_subscription_queue, require_command_transaction, resolve_queue_by_name, utf8_arg,
	},
};

mod columns;
mod lease;
mod payload;

const PROCEDURE: &str = "queue::claim";
static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::claim"));

pub struct QueueClaim;

impl Default for QueueClaim {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueClaim {
	pub fn new() -> Self {
		Self
	}
}

struct Lease {
	partition: Partition,
	row: RowNumber,
	attempt: u32,
	deadline: DateTime,
}

impl Procedure for QueueClaim {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueClaim {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(
		name = "queue::claim",
		level = "debug",
		skip_all,
		fields(queue = Empty, worker = Empty, requested = Empty, claimed = Empty)
	)]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 4)?;
		let worker = non_empty_utf8(&args[0], 0)?;
		let queue_name = utf8_arg(PROCEDURE, &args[1], 1)?;
		let count_max = positive_count(&args[2], 2)?;
		let lease_ttl = positive_duration(&args[3], 3)?;

		let span = Span::current();
		span.record("queue", queue_name.as_str());
		span.record("worker", worker.as_str());
		span.record("requested", count_max.count());

		let now = ctx.runtime_context.clock.now();
		let queue = resolve_queue_by_name(ctx.catalog, &mut *ctx.tx, &queue_name, &ctx.fragment)?;
		refuse_durable_subscription_queue(ctx.catalog, &mut *ctx.tx, &queue)?;

		claim_items(ctx.catalog, &mut *ctx.tx, now, &queue, &worker, count_max, lease_ttl)
	}
}

pub fn claim_items(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	now: DateTime,
	queue: &Queue,
	worker: &str,
	count_max: ClaimCount,
	lease_ttl: Duration,
) -> Result<ProcedureOutput, RoutineError> {
	let single = tx.single().clone();

	let leases = lease_due_items(tx, &single, queue, worker, count_max, lease_ttl, now)?;
	Span::current().record("claimed", leases.len());

	claimed_columns(catalog, tx, queue, worker, &leases)
}

fn non_empty_utf8(value: &Value, argument_index: usize) -> Result<String, RoutineError> {
	let text = utf8_arg(PROCEDURE, value, argument_index)?;
	if text.is_empty() {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: "worker id must not be empty".to_string(),
		});
	}
	Ok(text)
}

fn positive_count(value: &Value, argument_index: usize) -> Result<ClaimCount, RoutineError> {
	let count = match value {
		Value::Int8(v) => i128::from(*v),
		Value::Int16(v) => i128::from(*v),
		Value::Int32(v) => i128::from(*v),
		Value::Int64(v) => i128::from(*v),
		Value::Uint8(v) => i128::from(*v),
		Value::Uint16(v) => i128::from(*v),
		Value::Uint32(v) => i128::from(*v),
		Value::Uint64(v) => i128::from(*v),
		other => {
			return Err(RoutineError::ProcedureInvalidArgumentType {
				procedure: Fragment::internal(PROCEDURE),
				argument_index,
				expected: vec![ValueType::Int32, ValueType::Int64, ValueType::Uint64],
				actual: ArgumentType::of(other),
			});
		}
	};

	if count < 1 {
		return Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: format!("max_n must be at least 1, got {count}"),
		});
	}

	Ok(ClaimCount::new(count.min(i128::from(u32::MAX)) as u32))
}

fn positive_duration(value: &Value, argument_index: usize) -> Result<Duration, RoutineError> {
	match value {
		Value::Duration(duration) if duration.is_positive() => Ok(*duration),
		Value::Duration(_) => Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: "lease ttl must be positive".to_string(),
		}),
		other => Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(PROCEDURE),
			argument_index,
			expected: vec![ValueType::Duration],
			actual: ArgumentType::of(other),
		}),
	}
}

#[cfg(test)]
mod tests;
