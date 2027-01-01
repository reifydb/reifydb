// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{RowOverlayIndex, RowSlot},
};
use reifydb_core::retry::RetryStrategy;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	error::diagnostic::durable_subscription::{
		connect_revoked, records_not_encodable, source_flow_failed, subscription_dropped,
	},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		flow::FlowStatus,
		id::object::NamespaceId,
	},
	internal_error,
};
use reifydb_routine::procedure::queue::claim::claim_items;
use reifydb_routine_abi::output::ProcedureOutput;
use reifydb_runtime::actor::{
	context::Context,
	timers::TimerHandle,
	traits::{Actor, Directive},
};
use reifydb_subscription::delivery::DurableDelivery;
use reifydb_transaction_api::{queue::scheduling::counters::queue_partition_counters, transaction::Transaction};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value, datetime::DateTime, duration::Duration, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};

use crate::consumer::{
	DurableSubscriptionConsumers,
	connect::{is_policy_refusal, queue_name},
	park::Park,
	state::{CloseCause, ConsumerShared},
};

const CLAIM: &str = "durable subscription claim";

enum Claimed {
	Dropped,
	Records(ProcedureOutput),
}

enum Idle {
	Failed(String),
	Wait(Duration),
	Recheck,
}

#[derive(Debug)]
pub(crate) enum ConsumerMessage {
	Claim,
	Settled,
	LeaseEnd,
	Close,
}

enum Turn {
	Busy,
	Wait(Wait),
	Again,
	Close(CloseCause),
}

pub(crate) struct Wait {
	timer: TimerHandle,
	_park: Option<Park>,
}

impl Drop for Wait {
	fn drop(&mut self) {
		self.timer.cancel();
	}
}

pub(crate) struct ConsumerActor {
	consumers: DurableSubscriptionConsumers,
	shared: Arc<ConsumerShared>,
}

impl ConsumerActor {
	pub(crate) fn new(consumers: DurableSubscriptionConsumers, shared: Arc<ConsumerShared>) -> Self {
		Self {
			consumers,
			shared,
		}
	}

	fn turn(&self, ctx: &Context<ConsumerMessage>) -> Result<Turn, ValueError> {
		let engine = self.consumers.engine();
		let shared = &self.shared;

		if let Some(cause) = shared.closed() {
			return Ok(Turn::Close(cause));
		}

		if let Some(turn) = self.unfinished(ctx) {
			return Ok(turn);
		}

		if let Some(refusal) = authorize(engine, shared)? {
			return Ok(Turn::Close(CloseCause::Closed(connect_revoked(&shared.qualified(), refusal))));
		}

		let park = Park::park(engine.queue_wake(), shared.clone());

		let records = match claim(engine, shared)? {
			Claimed::Dropped => {
				return Ok(Turn::Close(CloseCause::Closed(subscription_dropped(&shared.qualified()))));
			}
			Claimed::Records(records) => records,
		};

		if !records.rows.is_empty() {
			drop(park);
			if let Some(cause) = deliver(shared, records)? {
				return Ok(Turn::Close(cause));
			}
			return Ok(self.unfinished(ctx).unwrap_or(Turn::Again));
		}

		Ok(match idle_check(engine, shared)? {
			Idle::Failed(reason) => {
				Turn::Close(CloseCause::Closed(source_flow_failed(&shared.qualified(), &reason)))
			}
			Idle::Wait(wait) => Turn::Wait(Wait {
				timer: ctx.schedule_once(wait, || ConsumerMessage::Claim),
				_park: Some(park),
			}),
			Idle::Recheck => Turn::Again,
		})
	}

	fn unfinished(&self, ctx: &Context<ConsumerMessage>) -> Option<Turn> {
		if self.shared.delivery.is_busy() {
			return Some(Turn::Busy);
		}
		self.wait_for_settle(ctx).map(Turn::Wait)
	}

	fn wait_for_settle(&self, ctx: &Context<ConsumerMessage>) -> Option<Wait> {
		let lease_end = self.shared.flight.lock().lease_end()?;
		let now = self.consumers.engine().clock().now();
		if lease_end <= now {
			return None;
		}
		Some(Wait {
			timer: ctx
				.schedule_once(lease_end.saturating_duration_since(now), || ConsumerMessage::LeaseEnd),
			_park: None,
		})
	}
}

impl Actor for ConsumerActor {
	type State = Option<Wait>;
	type Message = ConsumerMessage;

	fn init(&self, ctx: &Context<ConsumerMessage>) -> Option<Wait> {
		self.shared.actor.get_or_init(|| ctx.self_ref());
		self.shared.wake(ConsumerMessage::Claim);
		None
	}

	fn handle(
		&self,
		state: &mut Option<Wait>,
		_message: ConsumerMessage,
		ctx: &Context<ConsumerMessage>,
	) -> Directive {
		*state = None;
		self.shared.awake();

		let turn = self.turn(ctx).unwrap_or_else(|error| {
			panic!(
				"durable consumer {} of {} failed: {}",
				self.shared.id.format(),
				self.shared.qualified(),
				error
			)
		});

		match turn {
			Turn::Busy => Directive::Continue,
			Turn::Wait(wait) => {
				*state = Some(wait);
				Directive::Continue
			}
			Turn::Again => {
				self.shared.wake(ConsumerMessage::Claim);
				Directive::Yield
			}
			Turn::Close(cause) => {
				if let CloseCause::Closed(reason) = cause {
					self.shared.delivery.deliver_closed(self.shared.id, Some(reason));
				}
				self.consumers.engine().queue_wake().nudge(self.shared.queue, 1);
				Directive::Stop
			}
		}
	}

	fn post_stop(&self) {
		self.consumers.remove(&self.shared);
	}
}

fn authorize(engine: &StandardEngine, shared: &ConsumerShared) -> Result<Option<Diagnostic>, ValueError> {
	match engine.durable_subscription_authorize_connect(shared.identity, &shared.namespace, &shared.name) {
		Ok(()) => Ok(None),
		Err(error) if is_policy_refusal(&error) => Ok(Some(error.diagnostic())),
		Err(error) => Err(error),
	}
}

fn claim(engine: &StandardEngine, shared: &ConsumerShared) -> Result<Claimed, ValueError> {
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
}

fn idle_check(engine: &StandardEngine, shared: &ConsumerShared) -> Result<Idle, ValueError> {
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
	let in_flight = queue_partition_counters(tx.context(), tx.single(), queue.id)?
		.into_iter()
		.map(|(_, counters)| counters.in_flight)
		.sum();
	let due = catalog.queue_next_due_at(&mut tx, &queue)?;
	let poll = catalog.get_config_duration(ConfigKey::QueueLeaseTimeoutInterval);
	let cap = idle_cap(catalog.get_config_duration(ConfigKey::DurableSubscriptionIdleCap), in_flight, poll);

	Ok(Idle::Wait(idle_wait(due, engine.clock().now(), cap, poll)))
}

pub(crate) fn idle_cap(idle_cap: Duration, in_flight: u64, lease_timeout_interval: Duration) -> Duration {
	if in_flight > 0 {
		idle_cap.min(lease_timeout_interval)
	} else {
		idle_cap
	}
}

pub(crate) fn idle_wait(due: Option<DateTime>, now: DateTime, cap: Duration, poll: Duration) -> Duration {
	match due {
		Some(due) if due > now => due.saturating_duration_since(now).min(cap),
		Some(_) => cap.min(poll),
		None => cap,
	}
}

fn deliver(shared: &ConsumerShared, records: ProcedureOutput) -> Result<Option<CloseCause>, ValueError> {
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
