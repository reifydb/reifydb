// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::LazyLock};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::queue::{QueueItemStatus, decode_queue_item_state, encode_queue_item_state},
	key::queue::{QueueItemStateKey, QueuePartitionKey},
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, QueueError, RoutineError},
	output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use tracing::instrument;

use crate::procedure::{
	identity::set_attribute::extract_args,
	named_columns,
	queue::{
		refuse_durable_subscription_queue, require_command_transaction, resolve_queue_by_id, token::ClaimToken,
		utf8_arg,
	},
	single_row_output,
};

const PROCEDURE: &str = "queue::extend";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::extend"));

pub struct QueueExtend;

impl Default for QueueExtend {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueExtend {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for QueueExtend {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(named_columns(&[
			("item", TypeSpec::bare(ValueType::Uint64)),
			("attempt", TypeSpec::bare(ValueType::Uint32)),
			("deadline", TypeSpec::bare(ValueType::DateTime)),
		]))
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueExtend {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(name = "queue::extend", level = "debug", skip_all)]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 2)?;
		let raw_token = utf8_arg(PROCEDURE, &args[0], 0)?;
		let ttl = positive_duration(&args[1], 1)?;

		let token = ClaimToken::parse(PROCEDURE, &ctx.fragment, &raw_token)?;
		let now = ctx.runtime_context.clock.now();
		let queue = resolve_queue_by_id(ctx.catalog, &mut *ctx.tx, token.queue, &ctx.fragment)?;
		refuse_durable_subscription_queue(ctx.catalog, &mut *ctx.tx, &queue)?;

		extend_leases(&mut *ctx.tx, now, &ctx.fragment, &token, &raw_token, ttl)
	}
}

pub fn extend_leases(
	tx: &mut Transaction<'_>,
	now: DateTime,
	fragment: &Fragment,
	token: &ClaimToken,
	raw_token: &str,
	ttl: Duration,
) -> Result<ProcedureOutput, RoutineError> {
	let single = tx.single().clone();
	let context = tx.context().clone();

	let stale = |reason: &str| -> RoutineError {
		QueueError::ExtendStale {
			procedure: PROCEDURE,
			fragment: fragment.clone(),
			token: raw_token.to_string(),
			reason: reason.to_string(),
		}
		.into()
	};

	let lock_key = QueuePartitionKey::new(token.queue, token.partition.clone());
	let mut lease = single.begin_command_ranged(
		&context,
		[&lock_key.encode()],
		vec![QueueItemStateKey::partition_scan(token.queue, &token.partition).encode()],
	)?;

	let state_key = QueueItemStateKey::new(token.queue, token.partition.clone(), token.row);
	let Some(stored) = lease.get(from_ref(&state_key))?.remove(0) else {
		return Err(stale("the item has no scheduling state"));
	};
	let Some(mut state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
		return Err(stale("the item's scheduling state is unreadable"));
	};

	if state.status != QueueItemStatus::Leased {
		return Err(stale("the item is not leased"));
	}
	if state.attempt != token.attempt {
		return Err(stale("the lease has been reissued under a later attempt"));
	}

	let requested = now.add_duration(&ttl)?;
	let deadline = match state.lease_deadline {
		Some(existing) if existing > requested => existing,
		_ => requested,
	};
	state.lease_deadline = Some(deadline);

	lease.set(vec![(state_key.clone(), encode_queue_item_state(&state))])?;
	tx.start_lasting_save()?;
	lease.commit()?;

	Ok(single_row_output([
		("item", Value::Uint64(token.row.0)),
		("attempt", Value::Uint32(token.attempt)),
		("deadline", Value::DateTime(deadline)),
	]))
}

fn positive_duration(value: &Value, argument_index: usize) -> Result<Duration, RoutineError> {
	match value {
		Value::Duration(duration) if duration.is_positive() => Ok(*duration),
		Value::Duration(_) => Err(RoutineError::ProcedureExecutionFailed {
			procedure: Fragment::internal(PROCEDURE),
			reason: "ttl must be positive".to_string(),
		}),
		other => Err(RoutineError::ProcedureInvalidArgumentType {
			procedure: Fragment::internal(PROCEDURE),
			argument_index,
			expected: vec![ValueType::Duration],
			actual: ArgumentType::of(other),
		}),
	}
}
