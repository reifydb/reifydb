// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice, sync::LazyLock};

use reifydb_codec::row::{pod::EncodedPodRow, queue_attempt::EncodedQueueAttemptRow};
use reifydb_core::interface::store::SingleVersionGet;
use reifydb_model::{
	interface::catalog::queue::{
		AttemptOutcome, Queue, QueueAttemptRecord, QueueFailure, QueueItemState, QueueItemStatus,
		decode_queue_attempt, decode_queue_item_state, encode_queue_attempt, on_failure,
	},
	key::queue::{QueueAttemptKey, QueueItemStateKey, QueueKey},
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_transaction_api::{
	change::{QueueAckTransition, QueueRowAck, RowChange},
	transaction::Transaction,
};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};
use tracing::{Span, field::Empty, instrument};

use crate::procedure::{
	identity::set_attribute::extract_args,
	named_columns,
	queue::{
		refuse_durable_subscription_queue, require_command_transaction, resolve_queue_by_id, token::ClaimToken,
		utf8_arg,
	},
	single_row_output,
};

const PROCEDURE: &str = "queue::ack";
pub(crate) const STATUS_OK: &str = "ok";
pub(crate) const STATUS_REPEAT: &str = "repeat";
pub(crate) const STATUS_STALE: &str = "stale";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::ack"));

pub struct QueueAck;

impl Default for QueueAck {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueAck {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for QueueAck {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(outcome_columns())
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueAck {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(name = "queue::ack", level = "debug", skip_all, fields(status = Empty))]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 1)?;
		let raw_token = utf8_arg(PROCEDURE, &args[0], 0)?;

		record_outcome(PROCEDURE, AttemptOutcome::Ok, ctx, &raw_token, None)
	}
}

pub(crate) fn optional_utf8_arg(
	procedure: &'static str,
	value: &Value,
	argument_index: usize,
) -> Result<Option<String>, RoutineError> {
	match value {
		Value::None {
			..
		} => Ok(None),
		other => utf8_arg(procedure, other, argument_index).map(Some),
	}
}

pub(crate) fn outcome_name(outcome: AttemptOutcome) -> &'static str {
	match outcome {
		AttemptOutcome::Ok => "ok",
		AttemptOutcome::Err => "err",
		AttemptOutcome::Dead => "dead",
	}
}

pub(crate) fn record_outcome(
	procedure: &'static str,
	outcome: AttemptOutcome,
	ctx: &mut ProcedureContext<'_, '_>,
	raw_token: &str,
	response: Option<String>,
) -> Result<ProcedureOutput, RoutineError> {
	let token = ClaimToken::parse(procedure, &ctx.fragment, raw_token)?;
	let now = ctx.runtime_context.clock.now();
	let queue = resolve_queue_by_id(ctx.catalog, &mut *ctx.tx, token.queue, &ctx.fragment)?;
	refuse_durable_subscription_queue(ctx.catalog, &mut *ctx.tx, &queue)?;

	settle_items(&mut *ctx.tx, now, &queue, &token, outcome, response)
}

pub fn settle_items(
	tx: &mut Transaction<'_>,
	now: DateTime,
	queue: &Queue,
	token: &ClaimToken,
	outcome: AttemptOutcome,
	response: Option<String>,
) -> Result<ProcedureOutput, RoutineError> {
	let state = live_state(tx, token)?;
	let existing = existing_attempt(tx, token)?;

	let status = match (existing, state.as_ref()) {
		(Some(record), Some(state)) if record.outcome == outcome => {
			track(tx, queue, token, state, outcome, now);
			STATUS_OK
		}
		(Some(record), None) if record.outcome == outcome => STATUS_REPEAT,
		(Some(record), _) => {
			let anomaly = format!("conflicting late ack: {}", outcome_name(outcome));
			write_attempt(
				tx,
				token,
				QueueAttemptRecord {
					anomaly: Some(anomaly),
					..record
				},
			)?;
			STATUS_STALE
		}
		(None, Some(state)) => {
			write_attempt(
				tx,
				token,
				QueueAttemptRecord {
					worker: token.worker.clone(),
					outcome,
					response,
					finished_at: now,
					lost: false,
					anomaly: None,
				},
			)?;
			track(tx, queue, token, state, outcome, now);
			STATUS_OK
		}
		(None, None) => {
			write_attempt(
				tx,
				token,
				QueueAttemptRecord {
					worker: token.worker.clone(),
					outcome,
					response,
					finished_at: now,
					lost: false,
					anomaly: Some("stale: the lease this token names is no longer live".to_string()),
				},
			)?;
			STATUS_STALE
		}
	};

	Span::current().record("status", status);

	Ok(single_row_output([
		("status", Value::Utf8(status.to_string())),
		("item", Value::Uint64(token.row.0)),
		("attempt", Value::Uint32(token.attempt)),
	]))
}

pub(crate) fn outcome_columns() -> Vec<(String, TypeSpec)> {
	named_columns(&[
		("status", TypeSpec::bare(ValueType::Utf8)),
		("item", TypeSpec::bare(ValueType::Uint64)),
		("attempt", TypeSpec::bare(ValueType::Uint32)),
	])
}

fn live_state(tx: &Transaction<'_>, token: &ClaimToken) -> Result<Option<QueueItemState>, RoutineError> {
	let single = tx.single();
	let store = single.read_store();
	let key = QueueItemStateKey::encoded(token.queue, token.partition.clone(), token.row);

	let Some(stored) = SingleVersionGet::get(&store, tx.context(), slice::from_ref(&key))?.pop().flatten() else {
		return Ok(None);
	};
	let Some(state) = decode_queue_item_state(EncodedPodRow::view(&stored.bytes)) else {
		return Ok(None);
	};

	if state.status == QueueItemStatus::Leased && state.attempt == token.attempt {
		Ok(Some(state))
	} else {
		Ok(None)
	}
}

fn existing_attempt(tx: &mut Transaction<'_>, token: &ClaimToken) -> Result<Option<QueueAttemptRecord>, RoutineError> {
	let key = QueueAttemptKey::new(token.queue, token.row, token.attempt);
	Ok(tx.get(&[key.clone().into()])?
		.pop()
		.flatten()
		.and_then(|stored| decode_queue_attempt(EncodedQueueAttemptRow::view(&stored.bytes))))
}

fn write_attempt(tx: &mut Transaction<'_>, token: &ClaimToken, record: QueueAttemptRecord) -> Result<(), RoutineError> {
	tx.mark_read(&QueueKey::new(token.queue).into())?;
	let key = QueueAttemptKey::new(token.queue, token.row, token.attempt);
	tx.set(vec![(key.clone().into(), encode_queue_attempt(&record).into())])?;
	Ok(())
}

fn track(
	tx: &mut Transaction<'_>,
	queue: &Queue,
	token: &ClaimToken,
	state: &QueueItemState,
	outcome: AttemptOutcome,
	now: DateTime,
) {
	let transition = match outcome {
		AttemptOutcome::Ok => QueueAckTransition::Done,
		AttemptOutcome::Dead => QueueAckTransition::Dead,
		AttemptOutcome::Err => match on_failure(&queue.retry, state, now) {
			QueueFailure::Dead => QueueAckTransition::Dead,
			QueueFailure::Retry {
				backoff_until,
			} => QueueAckTransition::Retry {
				backoff_until,
			},
		},
	};

	tx.track_row_change(&[RowChange::QueueAck(QueueRowAck {
		queue_id: token.queue,
		partition: token.partition.clone(),
		key_hash: queue.ordered_by().is_some().then_some(state.key_hash),
		row_number: token.row,
		attempt: token.attempt,
		transition,
	})]);
}
