// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_codec::row::view::{RowOverlayIndex, RowSlot};
use reifydb_core::{
	error::diagnostic::durable_subscription::token_not_in_batch,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		queue::AttemptOutcome,
	},
	internal_error,
	retry::RetryStrategy,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_routine::procedure::queue::{ack::settle_items, extend::extend_leases, token::ClaimToken};
use reifydb_routine_abi::{
	error::{QueueError, RoutineError},
	output::ProcedureOutput,
};
use reifydb_subscription::delivery::DurableConsumerId;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::{Value, datetime::DateTime, duration::Duration},
};

use crate::consumer::{
	blocking,
	connect::lease_over_limit,
	request::Acknowledgement,
	state::{ConsumerShared, Flight},
};

const ACKNOWLEDGE: &str = "durable subscription acknowledge";
const EXTEND: &str = "durable subscription extend";
const STATUS_STALE: &str = "stale";

pub(crate) fn check_tokens<'a>(
	flight: &Flight,
	consumer: DurableConsumerId,
	tokens: impl IntoIterator<Item = &'a String>,
) -> Result<(), Diagnostic> {
	match flight.outside(tokens) {
		Some(token) => Err(token_not_in_batch(&consumer.format(), token)),
		None => Ok(()),
	}
}

pub(crate) fn outcomes(ack: Acknowledgement) -> Vec<(String, AttemptOutcome)> {
	let accepted = ack.accept.into_iter().map(|token| (token, AttemptOutcome::Ok));
	let released = ack.release.into_iter().map(|token| (token, AttemptOutcome::Err));
	let rejected = ack.reject.into_iter().map(|token| (token, AttemptOutcome::Dead));
	accepted.chain(released).chain(rejected).collect()
}

pub(crate) async fn acknowledge(
	engine: &StandardEngine,
	shared: &Arc<ConsumerShared>,
	ack: Acknowledgement,
) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
	let outcomes = outcomes(ack);
	let tokens: Vec<String> = outcomes.iter().map(|(token, _)| token.clone()).collect();

	if let Err(refusal) = check_tokens(&shared.flight.lock(), shared.id, &tokens) {
		return Ok(Err(refusal));
	}

	let stale = {
		let engine = engine.clone();
		let shared = shared.clone();
		blocking(ACKNOWLEDGE, move || settle(&engine, &shared, &outcomes)).await?
	};

	shared.flight.lock().settle(&tokens);
	shared.settled.notify_one();

	Ok(Ok(stale))
}

fn settle(
	engine: &StandardEngine,
	shared: &ConsumerShared,
	outcomes: &[(String, AttemptOutcome)],
) -> Result<Vec<String>, ValueError> {
	RetryStrategy::default().retry(engine.rng(), ACKNOWLEDGE, || {
		let catalog = engine.catalog();
		let mut command = engine.begin_command(shared.identity)?;
		let mut tx = Transaction::Command(&mut command);

		let Some(queue) = catalog.find_queue(&mut tx, shared.queue)? else {
			return Ok(outcomes.iter().map(|(token, _)| token.clone()).collect());
		};

		let now = engine.clock().now();
		let mut seen = HashSet::with_capacity(outcomes.len());
		let mut stale = Vec::new();
		for (raw_token, outcome) in outcomes {
			if !seen.insert(raw_token.as_str()) {
				stale.push(raw_token.clone());
				continue;
			}
			let token = ClaimToken::parse(ACKNOWLEDGE, &Fragment::None, raw_token)?;
			let settled = settle_items(&mut tx, now, &queue, &token, *outcome, None)?;
			if status_of(&settled)? == STATUS_STALE {
				stale.push(raw_token.clone());
			}
		}

		command.commit()?;
		Ok(stale)
	})
}

pub(crate) async fn extend(
	engine: &StandardEngine,
	shared: &Arc<ConsumerShared>,
	tokens: Vec<String>,
	by: Duration,
) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
	if let Err(refusal) = check_tokens(&shared.flight.lock(), shared.id, &tokens) {
		return Ok(Err(refusal));
	}

	let lease_max = engine.catalog().get_config_duration(ConfigKey::DurableSubscriptionLeaseMax);
	if by > lease_max {
		return Ok(Err(lease_over_limit("extend by", by, lease_max)));
	}

	let extended = {
		let engine = engine.clone();
		let shared = shared.clone();
		blocking(EXTEND, move || extend_tokens(&engine, &shared, tokens, by)).await?
	};

	{
		let mut flight = shared.flight.lock();
		for (token, deadline) in &extended.deadlines {
			flight.extend(token, *deadline);
		}
		flight.settle(&extended.stale);
	}
	shared.settled.notify_one();

	Ok(Ok(extended.stale))
}

struct Extended {
	deadlines: Vec<(String, DateTime)>,
	stale: Vec<String>,
}

fn extend_tokens(
	engine: &StandardEngine,
	shared: &ConsumerShared,
	tokens: Vec<String>,
	by: Duration,
) -> Result<Extended, ValueError> {
	let mut query = engine.begin_query(shared.identity)?;
	let mut tx = Transaction::Query(&mut query);
	let now = engine.clock().now();

	let mut extended = Extended {
		deadlines: Vec::with_capacity(tokens.len()),
		stale: Vec::new(),
	};
	for raw_token in tokens {
		let token = ClaimToken::parse(EXTEND, &Fragment::None, &raw_token)?;
		match extend_leases(&mut tx, now, &Fragment::None, &token, &raw_token, by) {
			Ok(lease) => {
				let deadline = deadline_of(&lease)?;
				extended.deadlines.push((raw_token, deadline));
			}
			Err(RoutineError::Queue(QueueError::ExtendStale {
				..
			})) => extended.stale.push(raw_token),
			Err(error) => return Err(error.into()),
		}
	}

	Ok(extended)
}

fn status_of(settled: &ProcedureOutput) -> Result<String, ValueError> {
	match first_value(settled, "status")? {
		Value::Utf8(status) => Ok(status),
		other => Err(internal_error!("a settled item must answer a utf8 status, got {:?}", other)),
	}
}

fn deadline_of(lease: &ProcedureOutput) -> Result<DateTime, ValueError> {
	match first_value(lease, "deadline")? {
		Value::DateTime(deadline) => Ok(deadline),
		other => Err(internal_error!("an extended lease must answer a datetime deadline, got {:?}", other)),
	}
}

fn first_value(answer: &ProcedureOutput, column: &str) -> Result<Value, ValueError> {
	let missing = || internal_error!("the answer of a queue call has no `{}` value", column);
	let index = answer.columns.iter().position(|(name, _)| name == column).ok_or_else(missing)?;
	let row = answer.rows.first().ok_or_else(missing)?;
	Ok(row.value(RowSlot::Overlay(RowOverlayIndex::try_from(index)?)))
}
