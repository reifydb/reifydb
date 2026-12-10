// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	error::diagnostic::durable_subscription::{
		connect_revoked, records_not_encodable, source_flow_failed, subscription_dropped,
	},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		flow::FlowStatus,
		id::object::NamespaceId,
	},
	internal_error,
	retry::RetryStrategy,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_routine::procedure::queue::claim::claim_items;
use reifydb_routine_abi::output::ProcedureOutput;
use reifydb_subscription::delivery::DurableDelivery;
use reifydb_transaction::{queue::scheduling::queue_partition_counters, transaction::Transaction};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value, datetime::DateTime, duration::Duration, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};
use tokio::{select, sync::watch::Receiver, time::sleep};

use crate::consumer::{
	DurableSubscriptionConsumers, blocking,
	connect::{is_policy_refusal, queue_name},
	park::Park,
	state::{CloseCause, ConsumerShared},
};

const CLAIM: &str = "durable subscription claim";
const IDLE_CHECK: &str = "durable subscription idle check";
const AUTHORIZE: &str = "durable subscription authorize";
const SIMULATED_CLOCK_POLL: Duration = Duration::from_milliseconds_const(5);

struct Registered {
	consumers: DurableSubscriptionConsumers,
	shared: Arc<ConsumerShared>,
}

impl Drop for Registered {
	fn drop(&mut self) {
		self.consumers.remove(&self.shared);
	}
}

enum Claimed {
	Dropped,
	Records(ProcedureOutput),
}

enum Idle {
	Failed(String),
	Wait(Duration),
	Recheck,
}

pub(crate) async fn run_consumer(
	consumers: DurableSubscriptionConsumers,
	shared: Arc<ConsumerShared>,
	mut closing: Receiver<Option<CloseCause>>,
) {
	let registered = Registered {
		consumers,
		shared,
	};
	let engine = registered.consumers.engine();
	let shared = &registered.shared;

	let cause = match consume(engine, shared, &mut closing).await {
		Ok(cause) => cause,
		Err(error) => {
			panic!("durable consumer {} of {} failed: {}", shared.id.format(), shared.qualified(), error)
		}
	};

	if let CloseCause::Closed(reason) = cause {
		shared.delivery.deliver_closed(shared.id, Some(reason));
	}
}

async fn consume(
	engine: &StandardEngine,
	shared: &Arc<ConsumerShared>,
	closing: &mut Receiver<Option<CloseCause>>,
) -> Result<CloseCause, ValueError> {
	let simulated_clock = shared.delivery.simulated_clock();

	loop {
		if let Some(cause) = closing.borrow_and_update().clone() {
			return Ok(cause);
		}

		if let Some(refusal) = authorize(engine, shared).await? {
			return Ok(CloseCause::Closed(connect_revoked(&shared.qualified(), refusal)));
		}

		let mut park = Park::park(engine.queue_wake(), shared.queue);

		let records = match claim(engine, shared).await? {
			Claimed::Dropped => {
				return Ok(CloseCause::Closed(subscription_dropped(&shared.qualified())));
			}
			Claimed::Records(records) => records,
		};

		if !records.rows.is_empty() {
			drop(park);
			if let Some(cause) = deliver(shared, records)? {
				return Ok(cause);
			}
			await_settle(engine, shared, closing, simulated_clock).await;
			continue;
		}

		let wait = match idle_check(engine, shared).await? {
			Idle::Failed(reason) => {
				return Ok(CloseCause::Closed(source_flow_failed(&shared.qualified(), &reason)));
			}
			Idle::Wait(wait) => wait,
			Idle::Recheck => continue,
		};

		select! {
			_ = park.notified() => {}
			_ = sleep(sleep_for(wait, simulated_clock).to_std()) => {}
			_ = closing.changed() => {}
		}
	}
}

async fn authorize(engine: &StandardEngine, shared: &Arc<ConsumerShared>) -> Result<Option<Diagnostic>, ValueError> {
	let engine = engine.clone();
	let shared = shared.clone();
	blocking(AUTHORIZE, move || {
		match engine.durable_subscription_authorize_connect(shared.identity, &shared.namespace, &shared.name) {
			Ok(()) => Ok(None),
			Err(error) if is_policy_refusal(&error) => Ok(Some(error.diagnostic())),
			Err(error) => Err(error),
		}
	})
	.await
}

async fn claim(engine: &StandardEngine, shared: &Arc<ConsumerShared>) -> Result<Claimed, ValueError> {
	let engine = engine.clone();
	let shared = shared.clone();
	blocking(CLAIM, move || {
		RetryStrategy::default().retry(engine.rng(), CLAIM, || {
			let catalog = engine.catalog();
			let mut command = engine.begin_command(shared.identity)?;
			let mut tx = Transaction::Command(&mut command);

			let Some(queue) = catalog.find_queue(&mut tx, shared.queue)? else {
				return Ok(Claimed::Dropped);
			};

			let records = claim_items(
				&catalog,
				&mut tx,
				engine.clock().now(),
				&queue,
				&shared.worker,
				shared.batch,
				shared.lease_ttl,
			)?;
			command.commit()?;

			Ok(Claimed::Records(records))
		})
	})
	.await
}

async fn idle_check(engine: &StandardEngine, shared: &Arc<ConsumerShared>) -> Result<Idle, ValueError> {
	let engine = engine.clone();
	let shared = shared.clone();
	blocking(IDLE_CHECK, move || {
		let catalog = engine.catalog();
		let mut query = engine.begin_query(shared.identity)?;
		let mut tx = Transaction::Query(&mut query);

		let flow = catalog.find_flow_by_name(
			&mut tx,
			NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
			&queue_name(shared.subscription),
		)?;
		let Some(flow) = flow else {
			return Ok(Idle::Recheck);
		};
		if let FlowStatus::Poisoned {
			reason,
		} = flow.status
		{
			return Ok(Idle::Failed(reason));
		}

		let Some(queue) = catalog.find_queue(&mut tx, shared.queue)? else {
			return Ok(Idle::Recheck);
		};
		let due = catalog.queue_next_due_at(&mut tx, &queue)?;
		let in_flight = queue_partition_counters(tx.context(), tx.single(), queue.id)?
			.into_iter()
			.map(|(_, counters)| counters.in_flight)
			.sum();
		let cap = idle_cap(
			catalog.get_config_duration(ConfigKey::DurableSubscriptionIdleCap),
			in_flight,
			catalog.get_config_duration(ConfigKey::QueueLeaseTimeoutInterval),
		);

		Ok(Idle::Wait(idle_wait(due, engine.clock().now(), cap)))
	})
	.await
}

pub(crate) fn idle_cap(idle_cap: Duration, in_flight: u64, lease_timeout_interval: Duration) -> Duration {
	if in_flight > 0 {
		idle_cap.min(lease_timeout_interval)
	} else {
		idle_cap
	}
}

pub(crate) fn idle_wait(due: Option<DateTime>, now: DateTime, cap: Duration) -> Duration {
	match due {
		Some(due) if due > now => due.saturating_duration_since(now).min(cap),
		_ => cap,
	}
}

fn sleep_for(wait: Duration, simulated_clock: bool) -> Duration {
	if simulated_clock {
		wait.min(SIMULATED_CLOCK_POLL)
	} else {
		wait
	}
}

fn deliver(shared: &Arc<ConsumerShared>, records: ProcedureOutput) -> Result<Option<CloseCause>, ValueError> {
	shared.flight.lock().begin(leases_of(&records)?);

	let layout = Arc::new(user_layout(&records)?);
	Ok(match shared.delivery.deliver_records(shared.id, layout, records.rows) {
		DurableDelivery::Delivered => None,
		DurableDelivery::Disconnected => Some(CloseCause::Disconnected),
		DurableDelivery::EncodeFailed {
			message,
		} => Some(CloseCause::Closed(records_not_encodable(&shared.id.format(), &message))),
	})
}

fn user_layout(records: &ProcedureOutput) -> Result<RowLayout, ValueError> {
	let columns = records
		.columns
		.iter()
		.enumerate()
		.filter(|(_, (name, _))| SystemColumn::from_name(name).is_none())
		.map(|(index, (name, spec))| {
			Ok(LayoutColumn {
				name: name.clone(),
				field_type: FieldType {
					optional: spec.optional,
					..FieldType::from(spec.value_type.clone())
				},
				slot: RowSlot::Overlay(RowOverlayIndex::try_from(index)?),
			})
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	Ok(RowLayout::new(columns))
}

fn leases_of(records: &ProcedureOutput) -> Result<Vec<(String, DateTime)>, ValueError> {
	let column = |name: &str| -> Result<RowSlot, ValueError> {
		let index = records
			.columns
			.iter()
			.position(|(column, _)| column == name)
			.ok_or_else(|| internal_error!("claimed records have no `{}` column", name))?;
		Ok(RowSlot::Overlay(RowOverlayIndex::try_from(index)?))
	};
	let token = column("token")?;
	let deadline = column("deadline")?;

	records.rows
		.iter()
		.map(|row| match (row.value(token), row.value(deadline)) {
			(Value::Utf8(token), Value::DateTime(deadline)) => Ok((token, deadline)),
			(token, deadline) => Err(internal_error!(
				"a claimed record must carry a utf8 token and a datetime deadline, got {:?} and {:?}",
				token,
				deadline
			)),
		})
		.collect()
}

async fn await_settle(
	engine: &StandardEngine,
	shared: &Arc<ConsumerShared>,
	closing: &mut Receiver<Option<CloseCause>>,
	simulated_clock: bool,
) {
	loop {
		let Some(lease_end) = shared.flight.lock().lease_end() else {
			return;
		};
		let now = engine.clock().now();
		if lease_end <= now {
			return;
		}
		let wait = sleep_for(lease_end.saturating_duration_since(now), simulated_clock);

		select! {
			_ = shared.settled.notified() => {}
			_ = sleep(wait.to_std()) => {}
			_ = closing.changed() => return,
		}
	}
}
